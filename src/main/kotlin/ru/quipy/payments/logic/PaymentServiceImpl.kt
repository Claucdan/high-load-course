package ru.quipy.payments.logic

import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import java.util.*

@Service
class PaymentSystemImpl(
    private val paymentAccounts: List<PaymentExternalSystemAdapter>,
) : PaymentService {
    companion object {
        val logger = LoggerFactory.getLogger(PaymentSystemImpl::class.java)
    }

    override suspend fun submitPaymentRequest(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
        submittedTransactionId: UUID,
    ) {
        for ((index, account) in paymentAccounts.withIndex()) {
            account.performPaymentAsync(paymentId, amount, paymentStartedAt, deadline, submittedTransactionId.takeIf { index == 0 })
        }
    }
}
