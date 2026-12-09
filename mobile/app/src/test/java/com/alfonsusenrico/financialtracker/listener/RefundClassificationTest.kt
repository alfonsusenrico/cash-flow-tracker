package com.alfonsusenrico.financialtracker.listener

import com.alfonsusenrico.financialtracker.listener.service.CaptureClassifier
import com.alfonsusenrico.financialtracker.listener.service.CaptureInput
import com.alfonsusenrico.financialtracker.listener.service.CaptureOutcome
import com.alfonsusenrico.financialtracker.listener.service.CaptureReason
import com.alfonsusenrico.financialtracker.listener.service.NotificationProcessor
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class RefundClassificationTest {

    @Test
    fun shopeePaySettledRefundQuotingPaymentClassifiesAsInboundIncome() {
        val title = "Pengembalian dana sebesar Rp42.500 berhasil"
        val body = "Pembayaran sebesar Rp42.500 ke Cloud Services telah dikembalikan."

        val summary = NotificationProcessor.extractDetectionSummary(
            packageName = "com.shopeepay.id",
            title = title,
            bodyText = body,
            bigText = body
        )
        assertTrue(summary.isFinancial)
        assertEquals("income", summary.eventClass)
        assertEquals("in", summary.expectedDirection)
        assertEquals(42500.0, summary.expectedAmount!!, 0.001)
        assertEquals("Cloud Services", summary.expectedCounterparty)
        assertEquals("ShopeePay", summary.sourceAccount)
        assertEquals("Refund", summary.categoryName)

        val decision = CaptureClassifier.classify(
            CaptureInput("com.shopeepay.id", title, body, body)
        )
        assertEquals(CaptureOutcome.SEND, decision.outcome)
        assertEquals(CaptureReason.RECOGNISED_TRANSACTION, decision.reason)
        assertEquals("in", decision.summary.expectedDirection)
    }

    @Test
    fun shopeeMainAppRefundResolvesAsShopeePayIncome() {
        val title = "Pengembalian dana sebesar Rp42.500 berhasil"
        val body = "Pembayaran sebesar Rp42.500 ke Cloud Services telah dikembalikan."

        val summary = NotificationProcessor.extractDetectionSummary("com.shopee.id", title, body, body)
        assertTrue(summary.isFinancial)
        assertEquals("in", summary.expectedDirection)
        assertEquals("ShopeePay", summary.sourceAccount)
        assertEquals("Cloud Services", summary.expectedCounterparty)
    }

    @Test
    fun englishPaymentRefundClassifiesAsInboundIncome() {
        val body = "Your payment of Rp75.000 to Studio Awan has been refunded."
        val summary = NotificationProcessor.extractDetectionSummary(
            packageName = "com.jago.digitalbanking",
            title = "Refund",
            bodyText = body,
            bigText = body
        )
        assertTrue(summary.isFinancial)
        assertEquals("income", summary.eventClass)
        assertEquals("in", summary.expectedDirection)
        assertEquals(75000.0, summary.expectedAmount!!, 0.001)
        assertEquals("Studio Awan", summary.expectedCounterparty)
        assertEquals("Bank Jago", summary.sourceAccount)

        val decision = CaptureClassifier.classify(
            CaptureInput("com.jago.digitalbanking", "Refund", body, body)
        )
        assertEquals(CaptureOutcome.SEND, decision.outcome)
        assertEquals(CaptureReason.RECOGNISED_TRANSACTION, decision.reason)
    }

    @Test
    fun fallbackSettledRefundWithoutStructuredClauseIsSent() {
        val body = "Rp60.000 has been refunded to your account."
        val decision = CaptureClassifier.classify(
            CaptureInput("com.jago.digitalbanking", "Refund", body, body)
        )
        assertEquals(CaptureOutcome.SEND, decision.outcome)
        assertEquals(CaptureReason.RECOGNISED_TRANSACTION, decision.reason)
    }

    @Test
    fun pendingOrFailedRefundNoticesStayLocal() {
        val cases = listOf(
            "Pengembalian dana sebesar Rp42.500 sedang diproses." to CaptureReason.HARD_NOISE,
            "Pengembalian dana sebesar Rp42.500 gagal." to CaptureReason.HARD_NOISE,
            "Refund of Rp42.500 failed." to CaptureReason.HARD_NOISE,
            "Permintaan pengembalian dana Rp42.500 untuk pembayaran ke Cloud Services berhasil diajukan." to CaptureReason.SETTLEMENT_UNPROVEN
        )
        for ((body, expectedReason) in cases) {
            val summary = NotificationProcessor.extractDetectionSummary("com.shopeepay.id", "Pengembalian dana", body, body)
            assertFalse("Unsettled refund must not match: $body", summary.isFinancial)

            val decision = CaptureClassifier.classify(
                CaptureInput("com.shopeepay.id", "Pengembalian dana", body, body)
            )
            assertEquals("Wrong outcome for: $body", CaptureOutcome.KEEP_LOCAL, decision.outcome)
            assertEquals("Wrong reason for: $body", expectedReason, decision.reason)
        }
    }

    @Test
    fun ordinaryGoPayPaymentStillClassifiesAsOutboundExpense() {
        val body = "Pembayaran sebesar Rp25.000 ke Kedai Awan berhasil"
        val summary = NotificationProcessor.extractDetectionSummary(
            packageName = "com.gojek.gopay",
            title = "Pembayaran berhasil",
            bodyText = body,
            bigText = body
        )
        assertTrue(summary.isFinancial)
        assertEquals("expense", summary.eventClass)
        assertEquals("out", summary.expectedDirection)
        assertEquals("GoPay", summary.sourceAccount)
        assertEquals("Kedai Awan", summary.expectedCounterparty)
    }

    @Test
    fun gopayPaymentRegexDoesNotMisfireOnShopeePayPackage() {
        val body = "Pembayaran sebesar Rp25.000 ke Kedai Awan berhasil"
        val summary = NotificationProcessor.extractDetectionSummary(
            packageName = "com.shopeepay.id",
            title = "Pembayaran berhasil",
            bodyText = body,
            bigText = body
        )
        assertFalse(summary.isFinancial)
    }
}
