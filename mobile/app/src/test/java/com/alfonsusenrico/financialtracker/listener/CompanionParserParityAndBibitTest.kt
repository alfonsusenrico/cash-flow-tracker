package com.alfonsusenrico.financialtracker.listener

import com.alfonsusenrico.financialtracker.listener.data.model.RawNotificationEntity
import com.alfonsusenrico.financialtracker.listener.registry.FinancialSourceRegistry
import com.alfonsusenrico.financialtracker.listener.service.CaptureClassifier
import com.alfonsusenrico.financialtracker.listener.service.CaptureInput
import com.alfonsusenrico.financialtracker.listener.service.CaptureOutcome
import com.alfonsusenrico.financialtracker.listener.service.NotificationProcessor
import com.alfonsusenrico.financialtracker.listener.ui.model.ActivityFilter
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class CompanionParserParityAndBibitTest {

    @Test fun centFormattedAmountsNeverMultiplyByHundred() {
        val jago = NotificationProcessor.extractDetectionSummary(
            packageName = "com.jago.digitalBanking",
            title = "Pocket Transfer",
            bodyText = "You've moved Rp500.000,00 from My Emergency Fund Pocket to your Tabungan Pocket.",
            bigText = null
        )
        assertTrue(jago.isFinancial)
        assertEquals(500000.0, jago.expectedAmount)
        assertEquals("internal", jago.expectedDirection)

        val shopee = NotificationProcessor.extractDetectionSummary(
            packageName = "com.shopeepay.id",
            title = "Top Up",
            bodyText = "Your Top up request of IDR 1,250,000.00 is successful and your current balance is IDR 1,250,000.00.",
            bigText = null
        )
        assertTrue(shopee.isFinancial)
        assertEquals(1250000.0, shopee.expectedAmount)
        assertEquals("in", shopee.expectedDirection)
    }

    @Test fun nonMoveJagoPocketWordingRequiresMoveVerb() {
        val added = NotificationProcessor.extractDetectionSummary(
            packageName = "com.jago.digitalBanking",
            title = "Pocket Update",
            bodyText = "Rp250.000 has been added into your Tabungan Pocket.",
            bigText = null
        )
        assertFalse(added.isFinancial)
    }

    @Test fun jagoTransferOutBcaRdnAndStockbitDepositMatchBackend() {
        val jagoOut = NotificationProcessor.extractDetectionSummary(
            packageName = "com.jago.digitalBanking",
            title = "Transfer Successful",
            bodyText = "You've transferred Rp625.000 to RAKA PURNAM. Need help? Contact Tanya Jago at 1500 746.",
            bigText = null
        )
        assertTrue(jagoOut.isFinancial)
        assertEquals(625000.0, jagoOut.expectedAmount)
        assertEquals("out", jagoOut.expectedDirection)
        assertEquals("RAKA PURNAM", jagoOut.expectedCounterparty)

        val rdn = NotificationProcessor.extractDetectionSummary(
            packageName = "com.bca.mybca.omni.android",
            title = "Financial Diary",
            bodyText = "RDN earning of IDR 225,180.00 at Account Transfer category.",
            bigText = null
        )
        assertTrue(rdn.isFinancial)
        assertEquals(225180.0, rdn.expectedAmount)
        assertEquals("in", rdn.expectedDirection)
        assertEquals("RDN BCA", rdn.sourceAccount)

        val deposit = NotificationProcessor.extractDetectionSummary(
            packageName = "com.stockbit.android",
            title = "Deposit Berhasil",
            bodyText = "Dana kamu senilai Rp225,180 sudah dapat digunakan",
            bigText = null
        )
        assertTrue(deposit.isFinancial)
        assertEquals(225180.0, deposit.expectedAmount)
        assertEquals("in", deposit.expectedDirection)
    }

    @Test fun gopayInboundIsPackageScopedAndUsesTransferMasuk() {
        val gopayIn = NotificationProcessor.extractDetectionSummary(
            packageName = "com.gojek.gopay",
            title = "GoPay",
            bodyText = "Anda telah menerima Raka Purnama sebanyak Rp150.000.",
            bigText = null
        )
        assertTrue(gopayIn.isFinancial)
        assertEquals(150000.0, gopayIn.expectedAmount)
        assertEquals("in", gopayIn.expectedDirection)
        assertEquals("Transfer Masuk", gopayIn.categoryName)

        val wrongPkg = NotificationProcessor.extractDetectionSummary(
            packageName = "com.shopeepay.id",
            title = "ShopeePay",
            bodyText = "Anda telah menerima Raka Purnama sebanyak Rp150.000.",
            bigText = null
        )
        assertFalse(wrongPkg.isFinancial)
    }

    @Test fun bibitIsRegisteredAndFiltersPromoVsSettledTopup() {
        assertTrue(FinancialSourceRegistry.isTargetFinancialApp("com.bibit.bibitid"))
        assertEquals("Bibit", FinancialSourceRegistry.getAppLabel("com.bibit.bibitid"))

        val settled = CaptureClassifier.classify(
            CaptureInput(
                packageName = "com.bibit.bibitid",
                title = "Transaksi Bibit Berhasil",
                bodyText = "Pembelian Reksa Dana Pasar Uang Rp500.000 berhasil",
                bigText = null
            )
        )
        assertEquals(CaptureOutcome.SEND, settled.outcome)

        val promo = CaptureClassifier.classify(
            CaptureInput(
                packageName = "com.bibit.bibitid",
                title = "Promo Bibit",
                bodyText = "Promo cashback reksa dana hingga Rp50.000",
                bigText = null
            )
        )
        assertEquals(CaptureOutcome.KEEP_LOCAL, promo.outcome)

        val unsettledMarket = CaptureClassifier.classify(
            CaptureInput(
                packageName = "com.bibit.bibitid",
                title = "Update NAB",
                bodyText = "Harga NAB Reksa Dana Rp1.500 hari ini",
                bigText = null
            )
        )
        assertEquals(CaptureOutcome.KEEP_LOCAL, unsettledMarket.outcome)

        val bibitRow = RawNotificationEntity(
            deviceId = "d1", packageName = "com.bibit.bibitid", appLabel = "Bibit",
            postTime = 1, payloadHash = "h1", title = "Bibit", bodyText = "Rp500.000 berhasil"
        )
        assertEquals(listOf(bibitRow), ActivityFilter.BIBIT.select(listOf(bibitRow), emptyList(), emptyList(), emptyList()))
    }
}
