package cn.ntit.crps_compose

import cn.ntit.crps_compose.util.NumberFormatter
import org.junit.Assert.assertEquals
import org.junit.Test

class NumberFormatterTest {
    @Test
    fun hexKeepsFullUnsigned16BitValueWithMinimumTwoDigits() {
        assertEquals("0x00", NumberFormatter.hex(0))
        assertEquals("0x0A", NumberFormatter.hex(0x0A))
        assertEquals("0xA200", NumberFormatter.hex(0xA200))
        assertEquals("0xFFFF", NumberFormatter.hex(0xFFFF))
    }
}
