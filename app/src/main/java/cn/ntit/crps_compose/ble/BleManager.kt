package cn.ntit.crps_compose.ble

import android.annotation.SuppressLint
import android.bluetooth.BluetoothAdapter
import android.bluetooth.BluetoothDevice
import android.bluetooth.BluetoothGatt
import android.bluetooth.BluetoothGattCallback
import android.bluetooth.BluetoothGattCharacteristic
import android.bluetooth.BluetoothGattDescriptor
import android.bluetooth.BluetoothGattService
import android.bluetooth.BluetoothManager
import android.bluetooth.BluetoothProfile
import android.bluetooth.le.BluetoothLeScanner
import android.bluetooth.le.ScanCallback
import android.bluetooth.le.ScanFilter
import android.bluetooth.le.ScanResult
import android.bluetooth.le.ScanSettings
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.os.ParcelUuid
import android.os.SystemClock
import android.util.Log
import androidx.core.content.ContextCompat
import cn.ntit.crps_compose.data.DynamicData
import cn.ntit.crps_compose.data.StaticData
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import org.json.JSONObject
import java.util.Collections
import java.util.UUID

enum class ConnectionProgress { CONNECTING, FIRST_PAIRING, VERIFYING, WAITING_FOR_DATA }

/**
 * BLE 管理器（协程化重写）。
 *
 * 移植自旧版 crps_re0 的 Java 实现，保留全部健壮性设计：
 * - GATT 操作队列 + 超时三层兜底（超时清队列 / g==gatt 过滤 / 空队列直接 return）
 * - 每个特征独立、有长度和时间限制的 UTF-8 JSON 拼包
 * - 意外断连自动重连（次数限制 + 间隔）
 * - 蓝牙关闭广播监听
 *
 * 状态通过 StateFlow/SharedFlow 暴露，UI 层 collectAsState 驱动 Compose。
 */
@SuppressLint("MissingPermission")
class BleManager private constructor(context: Context) {

    companion object {
        private const val TAG = "BleManager"

        // 连接状态
        const val STATE_DISCONNECTED = 0
        const val STATE_SCANNING = 1
        const val STATE_CONNECTING = 2
        const val STATE_CONNECTED = 3

        // UUID（与 ESP32 固件约定一致）
        private val SERVICE_UUID = UUID.fromString("00001815-0000-1000-8000-00805f9b34fb")
        private val CHAR_DATA_UUID = UUID.fromString("00002a56-0000-1000-8000-00805f9b34fb")
        private val CHAR_CTRL_UUID = UUID.fromString("00002a57-0000-1000-8000-00805f9b34fb")
        private val CHAR_STATIC_UUID = UUID.fromString("00002a58-0000-1000-8000-00805f9b34fb")
        private val CCCD_UUID = UUID.fromString("00002902-0000-1000-8000-00805f9b34fb")

        private const val DEVICE_NAME_PREFIX = "CRPS Monitor_"
        private const val MTU_SIZE = 247
        private const val SCAN_DURATION_MS = 7_000L
        private const val MAX_RECONNECT_ATTEMPTS = 3
        private const val GATT_OP_TIMEOUT_MS = 60_000L
        private const val RECONNECT_DELAY_MS = 2_000L
        private const val CONNECTION_TIMEOUT_MS = 60_000L

        @Volatile
        private var instance: BleManager? = null

        fun getInstance(context: Context): BleManager =
            instance ?: synchronized(this) {
                instance ?: BleManager(context.applicationContext).also { instance = it }
            }
    }

    data class ScannedDevice(val name: String, val address: String, val rssi: Int) {
        override fun toString(): String = name
    }

    // ==================== 对外状态流 ====================

    private val _connectionState = MutableStateFlow(STATE_DISCONNECTED)
    val connectionState: StateFlow<Int> = _connectionState.asStateFlow()

    private val _connectionProgress = MutableStateFlow(ConnectionProgress.CONNECTING)
    val connectionProgress: StateFlow<ConnectionProgress> = _connectionProgress.asStateFlow()

    private val _scannedDevices = MutableStateFlow<List<ScannedDevice>>(emptyList())
    val scannedDevices: StateFlow<List<ScannedDevice>> = _scannedDevices.asStateFlow()

    private val _scanFinishedEmpty = MutableStateFlow(false)
    val scanFinishedEmpty: StateFlow<Boolean> = _scanFinishedEmpty.asStateFlow()

    /** 当前已连接设备（含名称），供 UI 在自动连接/重连时也能显示选中设备 */
    private val _connectedDevice = MutableStateFlow<ScannedDevice?>(null)
    val connectedDevice: StateFlow<ScannedDevice?> = _connectedDevice.asStateFlow()

    private val _dynamicData = MutableStateFlow<DynamicData?>(null)
    val dynamicData: StateFlow<DynamicData?> = _dynamicData.asStateFlow()

    private val _staticData = MutableStateFlow<StaticData?>(null)
    val staticData: StateFlow<StaticData?> = _staticData.asStateFlow()
    private val _staticPackets = MutableSharedFlow<Unit>(extraBufferCapacity = 1)
    val staticPackets: SharedFlow<Unit> = _staticPackets.asSharedFlow()

    @Volatile
    var sessionId = 0L
        private set

    private val _errorEvents = MutableSharedFlow<String>(extraBufferCapacity = 16)
    val errorEvents: SharedFlow<String> = _errorEvents.asSharedFlow()

    // ==================== 内部状态 ====================

    private val appContext: Context = context.applicationContext
    private val bluetoothManager: BluetoothManager =
        context.getSystemService(Context.BLUETOOTH_SERVICE) as BluetoothManager
    private val bluetoothAdapter: BluetoothAdapter? = bluetoothManager.adapter

    private var scanner: BluetoothLeScanner? = null
    private var activeScanCallback: ScanCallback? = null
    private var gatt: BluetoothGatt? = null

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Main.immediate)

    private var reconnectAttempts = 0
    private var lastConnectedAddress: String? = null
    private var isScanning = false
    private var userInitiatedDisconnect = false
    private var servicesRequested = false
    private var servicesReady = false
    private var controlReady = false
    private var receivedDynamic = false
    private var pairingInProgress = false
    private var reconnectRequiresBond = false
    private var powerWriteCallback: ((Boolean) -> Unit)? = null
    private val pendingSubscriptions = mutableSetOf<UUID>()

    // JSON 拼包缓冲区
    private val jsonBufferData = JsonFrameBuffer()
    private val jsonBufferStatic = JsonFrameBuffer()

    // GATT 操作队列
    private val gattQueue = Collections.synchronizedList(ArrayList<Runnable>())
    private var gattBusy = false

    // 各类取消句柄
    private var scanTimeoutJob: Job? = null
    private var gattOpTimeoutJob: Job? = null
    private var reconnectJob: Job? = null
    private var reconnectTimeoutJob: Job? = null

    // ==================== 蓝牙关闭广播 ====================

    private val bluetoothStateReceiver = object : BroadcastReceiver() {
        override fun onReceive(context: Context?, intent: Intent?) {
            val state = intent?.getIntExtra(BluetoothAdapter.EXTRA_STATE, BluetoothAdapter.ERROR)
            if (state == BluetoothAdapter.STATE_OFF) {
                val wasActive = _connectionState.value != STATE_DISCONNECTED
                disconnect()
                if (wasActive) postError("蓝牙已关闭")
            }
        }
    }

    private val bondStateReceiver = object : BroadcastReceiver() {
        override fun onReceive(context: Context?, intent: Intent?) {
            if (intent?.action != BluetoothDevice.ACTION_BOND_STATE_CHANGED) return
            val device = intent.getParcelableExtra<BluetoothDevice>(BluetoothDevice.EXTRA_DEVICE) ?: return
            val state = intent.getIntExtra(BluetoothDevice.EXTRA_BOND_STATE, BluetoothDevice.ERROR)
            val previous = intent.getIntExtra(BluetoothDevice.EXTRA_PREVIOUS_BOND_STATE, BluetoothDevice.ERROR)
            val session = sessionId
            val expectedGatt = gatt
            scope.launch { handleBondStateChanged(device, previous, state, session, expectedGatt) }
        }
    }

    init {
        // 蓝牙系统广播可能来自独立的蓝牙进程。
        ContextCompat.registerReceiver(
            appContext, bluetoothStateReceiver,
            IntentFilter(BluetoothAdapter.ACTION_STATE_CHANGED),
            ContextCompat.RECEIVER_EXPORTED,
        )
        ContextCompat.registerReceiver(
            appContext, bondStateReceiver,
            IntentFilter(BluetoothDevice.ACTION_BOND_STATE_CHANGED),
            ContextCompat.RECEIVER_EXPORTED,
        )
    }

    // ==================== 基础查询 ====================

    fun isBluetoothEnabled(): Boolean = bluetoothAdapter?.isEnabled == true

    fun isDeviceBonded(address: String): Boolean = runCatching {
        bluetoothAdapter?.getRemoteDevice(address)?.bondState == BluetoothDevice.BOND_BONDED
    }.getOrDefault(false)

    fun getLastConnectedAddress(): String? = lastConnectedAddress

    fun setLastConnectedAddress(address: String?) {
        lastConnectedAddress = address
    }

    // ==================== 扫描 ====================

    fun startScan() {
        if (isScanning) return
        _scannedDevices.value = emptyList()
        _scanFinishedEmpty.value = false
        scanner = try {
            if (bluetoothAdapter?.isEnabled != true) {
                postError("蓝牙未开启")
                setConnectionState(STATE_DISCONNECTED)
                return
            }
            bluetoothAdapter.bluetoothLeScanner
        } catch (e: SecurityException) {
            postError("扫描失败：缺少蓝牙权限")
            setConnectionState(STATE_DISCONNECTED)
            return
        }
        if (scanner == null) {
            postError("蓝牙扫描器不可用，请重新开启蓝牙")
            setConnectionState(STATE_DISCONNECTED)
            return
        }

        val callback = createScanCallback()
        activeScanCallback = callback
        isScanning = true
        setConnectionState(STATE_SCANNING)

        val filter = ScanFilter.Builder()
            .setDeviceName(null)
            .setServiceUuid(ParcelUuid(SERVICE_UUID))
            .build()
        val settings = ScanSettings.Builder()
            .setScanMode(ScanSettings.SCAN_MODE_LOW_LATENCY)
            .build()

        try {
            scanner!!.startScan(listOf(filter), settings, callback)
        } catch (e: SecurityException) {
            postError("扫描失败：缺少蓝牙权限")
            isScanning = false
            activeScanCallback = null
            setConnectionState(STATE_DISCONNECTED)
            return
        }

        scanTimeoutJob?.cancel()
        scanTimeoutJob = scope.launch {
            delay(SCAN_DURATION_MS)
            finishScan(callback)
        }
    }

    private fun finishScan(callback: ScanCallback) {
        if (!isScanning || activeScanCallback !== callback) return
        stopScan()
        _scanFinishedEmpty.value = _scannedDevices.value.isEmpty()
    }

    /** 内部停止扫描（连接前调用，不改变连接状态） */
    private fun stopScanInternal() {
        _scanFinishedEmpty.value = false
        if (!isScanning) return
        isScanning = false
        val callback = activeScanCallback
        activeScanCallback = null
        scanner?.let { s ->
            try {
                if (callback != null) s.stopScan(callback)
            } catch (e: Exception) {
                Log.w(TAG, "Failed to stop scan", e)
            }
        }
        scanTimeoutJob?.cancel()
    }

    fun stopScan() {
        stopScanInternal()
        if (_connectionState.value == STATE_SCANNING) {
            setConnectionState(STATE_DISCONNECTED)
        }
    }

    private fun createScanCallback() = object : ScanCallback() {
        override fun onScanResult(callbackType: Int, result: ScanResult) {
            if (!isScanning || activeScanCallback !== this) return
            val device: BluetoothDevice = result.device
            val name = device.name ?: return
            if (!name.startsWith(DEVICE_NAME_PREFIX)) return

            val address = device.address
            val current = _scannedDevices.value
            if (current.none { it.address == address }) {
                _scannedDevices.value = current + ScannedDevice(name, address, result.rssi)
            }
        }

        override fun onScanFailed(errorCode: Int) {
            if (!isScanning || activeScanCallback !== this) return
            postError("扫描失败: $errorCode")
            // 立即回到未连接并取消扫描超时，否则 UI 要空等 7s
            stopScan()
        }
    }

    // ==================== 连接 ====================

    fun connect(address: String) {
        if (bluetoothAdapter == null || !bluetoothAdapter!!.isEnabled) {
            postError("蓝牙未开启")
            return
        }
        // 主动连接：屏蔽 disconnectGatt 触发的延迟回调
        userInitiatedDisconnect = true
        stopScanInternal()
        disconnectGatt()
        lastConnectedAddress = address
        reconnectAttempts = 0
        reconnectRequiresBond = false
        doConnect(address)
    }

    private fun doConnect(address: String) {
        sessionId++
        reconnectJob?.cancel()
        reconnectTimeoutJob?.cancel()

        gatt?.let {
            it.disconnect()
            it.close()
            gatt = null
        }

        val device: BluetoothDevice = try {
            bluetoothAdapter!!.getRemoteDevice(address)
        } catch (e: IllegalArgumentException) {
            postError("无效的设备地址: $address")
            setConnectionState(STATE_DISCONNECTED)
            return
        }

        setConnectionState(STATE_CONNECTING)
        reconnectRequiresBond = reconnectRequiresBond || device.bondState == BluetoothDevice.BOND_BONDED
        gatt = device.connectGatt(appContext, false, gattCallback, BluetoothDevice.TRANSPORT_LE)
        pairingInProgress = device.bondState == BluetoothDevice.BOND_BONDING
        reconnectRequiresBond = reconnectRequiresBond || pairingInProgress
        updateConnectionProgress()
        // GATT 创建后复位标志：旧 GATT 的延迟回调由 g != this.gatt 过滤
        userInitiatedDisconnect = false
        val expectedGatt = gatt
        reconnectTimeoutJob = scope.launch {
            delay(CONNECTION_TIMEOUT_MS)
            if (gatt === expectedGatt && _connectionState.value == STATE_CONNECTING) {
                failConnection("连接或配对超时，请重试")
            }
        }
    }

    fun disconnect() {
        userInitiatedDisconnect = true
        stopScanInternal()
        reconnectJob?.cancel()
        reconnectTimeoutJob?.cancel()
        disconnectGatt()
        _connectedDevice.value = null
        setConnectionState(STATE_DISCONNECTED)
    }

    private fun disconnectGatt() {
        sessionId++
        powerWriteCallback?.invoke(false)
        powerWriteCallback = null
        reconnectTimeoutJob?.cancel()
        servicesRequested = false
        servicesReady = false
        controlReady = false
        receivedDynamic = false
        pairingInProgress = false
        _connectionProgress.value = ConnectionProgress.CONNECTING
        pendingSubscriptions.clear()
        gatt?.let {
            it.disconnect()
            it.close()
            gatt = null
        }
        synchronized(gattQueue) {
            gattQueue.clear()
            gattBusy = false
        }
        gattOpTimeoutJob?.cancel()
        jsonBufferData.clear()
        jsonBufferStatic.clear()
        _dynamicData.value = null
        _staticData.value = null
        _connectedDevice.value = null
        _scannedDevices.value = emptyList()
        _scanFinishedEmpty.value = false
    }

    // ==================== 写入控制 ====================

    fun sendPowerCommand(powerOn: Boolean, token: Long?, onWritten: (Boolean) -> Unit): Boolean {
        if (_connectionState.value != STATE_CONNECTED) return false
        val g = gatt ?: return false
        val service: BluetoothGattService = g.getService(SERVICE_UUID) ?: return false
        val ctrlChar: BluetoothGattCharacteristic = service.getCharacteristic(CHAR_CTRL_UUID) ?: return false

        enqueueGattOperation {
            if (g !== gatt) return@enqueueGattOperation
            val bytes = ByteArray(if (token == null) 1 else 5)
            bytes[0] = if (powerOn) 1 else 0
            if (token != null) for (i in 0..3) bytes[i + 1] = (token shr (8 * i)).toByte()
            ctrlChar.value = bytes
            ctrlChar.writeType = BluetoothGattCharacteristic.WRITE_TYPE_DEFAULT
            powerWriteCallback = onWritten
            if (!g.writeCharacteristic(ctrlChar)) {
                Log.w(TAG, "writeCharacteristic returned false")
                postError("写入命令失败")
                powerWriteCallback = null
                onWritten(false)
                processNextGattOperation()
            }
        }
        return true
    }

    // ==================== GATT 回调 ====================

    private val gattCallback = object : BluetoothGattCallback() {
        override fun onConnectionStateChange(g: BluetoothGatt, status: Int, newState: Int) {
            scope.launch {
                if (g !== gatt) return@launch
                if (status != BluetoothGatt.GATT_SUCCESS) {
                    handleUnexpectedDisconnect()
                } else if (newState == BluetoothProfile.STATE_CONNECTED) {
                    userInitiatedDisconnect = false
                    reconnectJob?.cancel()
                    updateConnectionProgress()
                    if (!g.requestMtu(MTU_SIZE)) discoverServices(g)
                } else if (newState == BluetoothProfile.STATE_DISCONNECTED) {
                    if (!userInitiatedDisconnect) {
                        handleUnexpectedDisconnect()
                    } else {
                        setConnectionState(STATE_DISCONNECTED)
                    }
                }
            }
        }

        override fun onMtuChanged(g: BluetoothGatt, mtu: Int, status: Int) {
            scope.launch {
                if (g !== gatt) return@launch
                discoverServices(g)
            }
        }

        override fun onServicesDiscovered(g: BluetoothGatt, status: Int) {
            scope.launch {
                if (g !== gatt) return@launch
                if (servicesReady) return@launch
                val service = g.getService(SERVICE_UUID)
                val control = service?.getCharacteristic(CHAR_CTRL_UUID)
                if (status != BluetoothGatt.GATT_SUCCESS || service == null || control == null ||
                    (control.properties and BluetoothGattCharacteristic.PROPERTY_WRITE) == 0) {
                    failConnection("设备缺少所需服务或控制特征")
                    return@launch
                }
                if (!enableNotification(g, service, CHAR_DATA_UUID) || !enableNotification(g, service, CHAR_STATIC_UUID)) {
                    failConnection("通知注册失败")
                    return@launch
                }
                if (g !== gatt) return@launch
                servicesReady = true
                updateConnectionProgress()
                if ((control.properties and BluetoothGattCharacteristic.PROPERTY_READ) != 0) {
                    enqueueGattOperation {
                        if (g === gatt && !g.readCharacteristic(control)) failConnection("无法验证控制连接")
                    }
                } else controlReady = true // Legacy firmware: readiness still requires a complete dynamic packet.
                markReady()
            }
        }

        override fun onCharacteristicRead(g: BluetoothGatt, characteristic: BluetoothGattCharacteristic, status: Int) {
            scope.launch {
                if (g !== gatt || characteristic.uuid != CHAR_CTRL_UUID) return@launch
                if (status != BluetoothGatt.GATT_SUCCESS) {
                    failConnection("控制认证失败，请核对设备配对码")
                    return@launch
                }
                controlReady = true
                processNextGattOperation()
                markReady()
            }
        }

        override fun onCharacteristicChanged(
            g: BluetoothGatt,
            characteristic: BluetoothGattCharacteristic,
        ) {
            if (g !== gatt) return
            val value = characteristic.value?.copyOf() ?: return
            // 拼包缓冲区，按 UUID 维护
            val buffer = when (characteristic.uuid) {
                CHAR_DATA_UUID -> jsonBufferData
                CHAR_STATIC_UUID -> jsonBufferStatic
                else -> return
            }
            tryParseAndDispatch(characteristic.uuid, buffer, value, g)
        }

        override fun onCharacteristicWrite(
            g: BluetoothGatt,
            characteristic: BluetoothGattCharacteristic,
            status: Int,
        ) {
            scope.launch {
                if (g !== gatt) return@launch
                if (characteristic.uuid != CHAR_CTRL_UUID) return@launch
                val callback = powerWriteCallback
                powerWriteCallback = null
                callback?.invoke(status == BluetoothGatt.GATT_SUCCESS)
                if (status != BluetoothGatt.GATT_SUCCESS) postError("写入失败 status=$status")
                processNextGattOperation()
            }
        }

        override fun onDescriptorWrite(
            g: BluetoothGatt,
            descriptor: BluetoothGattDescriptor,
            status: Int,
        ) {
            scope.launch {
                if (g !== gatt) return@launch
                if (status != BluetoothGatt.GATT_SUCCESS) {
                    failConnection("通知启用失败")
                    return@launch
                }
                if (!pendingSubscriptions.remove(descriptor.characteristic.uuid)) return@launch
                processNextGattOperation()
                markReady()
            }
        }
    }

    // ==================== 内部方法 ====================

    private fun discoverServices(g: BluetoothGatt) {
        if (servicesRequested) return
        servicesRequested = true
        if (!g.discoverServices()) failConnection("无法发现设备服务")
    }

    private fun failConnection(message: String) {
        userInitiatedDisconnect = true
        disconnectGatt()
        setConnectionState(STATE_DISCONNECTED)
        postError(message)
    }

    private fun markReady() {
        updateConnectionProgress()
        if (gatt != null && servicesReady && controlReady && receivedDynamic && pendingSubscriptions.isEmpty() &&
            _connectionState.value == STATE_CONNECTING) {
            reconnectTimeoutJob?.cancel()
            reconnectAttempts = 0
            reconnectRequiresBond = reconnectRequiresBond || gatt?.device?.bondState == BluetoothDevice.BOND_BONDED
            updateConnectedDevice()
            setConnectionState(STATE_CONNECTED)
        }
    }

    private fun updateConnectionProgress() {
        if (_connectionState.value != STATE_CONNECTING) return
        _connectionProgress.value = when {
            gatt?.device?.bondState == BluetoothDevice.BOND_BONDING -> ConnectionProgress.FIRST_PAIRING
            servicesReady && controlReady && pendingSubscriptions.isEmpty() -> ConnectionProgress.WAITING_FOR_DATA
            servicesReady || gatt?.device?.bondState == BluetoothDevice.BOND_BONDED -> ConnectionProgress.VERIFYING
            else -> ConnectionProgress.CONNECTING
        }
    }

    private fun handleBondStateChanged(device: BluetoothDevice, previous: Int, state: Int, session: Long, expectedGatt: BluetoothGatt?) {
        if (session != sessionId || expectedGatt == null || expectedGatt !== gatt ||
            _connectionState.value != STATE_CONNECTING || device.address != expectedGatt.device.address ||
            state != device.bondState) return
        if (state == BluetoothDevice.BOND_NONE && previous == BluetoothDevice.BOND_BONDING && pairingInProgress) {
            failConnection("配对已取消或失败，请重新连接")
            return
        }
        pairingInProgress = state == BluetoothDevice.BOND_BONDING
        reconnectRequiresBond = reconnectRequiresBond || pairingInProgress || state == BluetoothDevice.BOND_BONDED
        updateConnectionProgress()
    }

    private fun enableNotification(g: BluetoothGatt, service: BluetoothGattService, charUuid: UUID): Boolean {
        val characteristic = service.getCharacteristic(charUuid) ?: return false
        if ((characteristic.properties and BluetoothGattCharacteristic.PROPERTY_NOTIFY) == 0 ||
            !g.setCharacteristicNotification(characteristic, true)) return false
        val descriptor = characteristic.getDescriptor(CCCD_UUID) ?: return true
        descriptor.value = BluetoothGattDescriptor.ENABLE_NOTIFICATION_VALUE
        pendingSubscriptions.add(charUuid)
        enqueueGattOperation {
            if (g === gatt && !g.writeDescriptor(descriptor)) failConnection("通知启用失败")
        }
        return true
    }

    private fun tryParseAndDispatch(uuid: UUID, buffer: JsonFrameBuffer, value: ByteArray, expectedGatt: BluetoothGatt?) {
        val session = sessionId
        scope.launch(Dispatchers.Main) {
            if (session != sessionId || expectedGatt !== gatt) return@launch
            buffer.consume(value, SystemClock.elapsedRealtime()) { json -> parseAndDispatch(uuid, json) }
        }
    }

    private fun parseAndDispatch(uuid: UUID, json: String) {
        try {
            val obj = JSONObject(json)
            when (uuid) {
                CHAR_DATA_UUID -> {
                    _dynamicData.value = DynamicData.parse(obj)
                    receivedDynamic = true
                    markReady()
                }
                CHAR_STATIC_UUID -> {
                    _staticData.value = StaticData.parse(obj)
                    _staticPackets.tryEmit(Unit)
                }
            }
        } catch (e: Exception) {
            Log.w(TAG, "JSON parse failed", e)
        }
    }

    private fun handleUnexpectedDisconnect() {
        if (pairingInProgress || gatt?.device?.bondState == BluetoothDevice.BOND_BONDING) {
            failConnection("配对期间连接已断开，请重新连接")
            return
        }
        if (reconnectRequiresBond && lastConnectedAddress?.let { isDeviceBonded(it) } != true) {
            failConnection("设备绑定已移除，请重新选择设备")
            return
        }
        disconnectGatt()
        if (reconnectAttempts < MAX_RECONNECT_ATTEMPTS && lastConnectedAddress != null) {
            reconnectAttempts++
            setConnectionState(STATE_CONNECTING)
            reconnectJob?.cancel()
            reconnectTimeoutJob?.cancel()
            reconnectJob = scope.launch {
                delay(RECONNECT_DELAY_MS)
                if (!userInitiatedDisconnect && lastConnectedAddress != null) {
                    val address = lastConnectedAddress!!
                    if (reconnectRequiresBond && !isDeviceBonded(address)) {
                        failConnection("设备绑定已移除，请重新选择设备")
                    } else {
                        doConnect(address)
                    }
                }
            }
        } else {
            // 重连次数耗尽：关闭 gatt 避免资源泄漏
            disconnectGatt()
            setConnectionState(STATE_DISCONNECTED)
            postError("连接已断开")
        }
    }

    private fun setConnectionState(state: Int) {
        _connectionState.value = state
    }

    /** 连接成功后更新当前已连接设备（含名称），供 UI 在自动连接/重连时也能显示选中设备 */
    private fun updateConnectedDevice() {
        val addr = lastConnectedAddress
        if (addr == null) {
            _connectedDevice.value = null
            return
        }
        val scanned = _scannedDevices.value.firstOrNull { it.address == addr }
        val name = scanned?.name
            ?: runCatching { bluetoothAdapter?.getRemoteDevice(addr)?.name }.getOrNull()
            ?: addr
        _connectedDevice.value = ScannedDevice(name, addr, scanned?.rssi ?: 0)
    }

    private fun postError(message: String) {
        _errorEvents.tryEmit(message)
    }

    // ==================== GATT 操作队列 ====================

    private fun enqueueGattOperation(operation: Runnable) {
        synchronized(gattQueue) {
            gattQueue.add(operation)
            if (!gattBusy) {
                processNextGattOperation()
            }
        }
    }

    private fun processNextGattOperation() {
        synchronized(gattQueue) {
            // 取消上一条 op 的超时（无论成功失败都会走到这里）
            gattOpTimeoutJob?.cancel()
            if (gattQueue.isEmpty()) {
                gattBusy = false
                return
            }
            gattBusy = true
            val op = gattQueue.removeAt(0)
            val session = sessionId
            // Install the deadline before an immediate failure can start the next operation.
            gattOpTimeoutJob = scope.launch {
                delay(GATT_OP_TIMEOUT_MS)
                synchronized(gattQueue) {
                    if (session == sessionId && gattBusy) {
                        failConnection("蓝牙操作或配对超时，请重新连接")
                    }
                }
            }
            scope.launch { op.run() }
        }
    }
}
