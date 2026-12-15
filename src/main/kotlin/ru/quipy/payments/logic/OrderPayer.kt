package ru.quipy.payments.logic

import com.zaxxer.hikari.HikariDataSource
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.domain.Event
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.api.PaymentSubmittedEvent
import java.time.Duration
import java.util.*
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import kotlin.math.ceil

@Service
class OrderPayer(
    registry: MeterRegistry,
    accountProperties: List<PaymentAccountProperties>,
    @Value("\${payment.executor.workers:0}") configuredWorkers: Int,
    @Value("\${payment.executor.queue-capacity:0}") configuredQueueCapacity: Int,
    dataSource: HikariDataSource,
) {
    companion object {
        private const val QUEUE_WAIT_MILLIS = 500L

        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    private val acceptedCounter = registry.counter("payment.accepted")
    private val completedCounter = registry.counter("payment.completed")
    private val queueRejectedCounter = registry.counter("payment.rejected", "reason", "queue_full")
    private val deadlineRejectedCounter = registry.counter("payment.rejected", "reason", "deadline")
    private val processingTimeMillis = accountProperties.sumOf { it.averageProcessingTime.toMillis().coerceAtLeast(1) }
    private val requestRate = accountProperties.minOf { it.rateLimitPerSec.toDouble() }
    private val providerParallelism = accountProperties.maxOf { it.parallelRequests }
    private val databaseConnections = dataSource.maximumPoolSize
    private val workerCount = configuredWorkers.takeIf { it > 0 } ?: databaseConnections
    private val processingRate = minOf(requestRate, providerParallelism * 1_000.0 / processingTimeMillis)

    @OptIn(ExperimentalCoroutinesApi::class)
    private val paymentScope = CoroutineScope(SupervisorJob() + Dispatchers.IO.limitedParallelism(databaseConnections))

    private val queueCapacity =
        configuredQueueCapacity.takeIf { it > 0 } ?: maxOf(1, (processingRate * QUEUE_WAIT_MILLIS / 1_000).toInt())

    private val paymentExecutor =
        ThreadPoolExecutor(
            workerCount,
            workerCount,
            0L,
            TimeUnit.MILLISECONDS,
            LinkedBlockingQueue(queueCapacity),
            NamedThreadFactory("payment-submission-executor"),
            ThreadPoolExecutor.AbortPolicy(),
        )

    init {
        Gauge.builder("payment.executor.queued", paymentExecutor) { it.queue.size.toDouble() }.register(registry)
        Gauge.builder("payment.executor.active", paymentExecutor) { it.activeCount.toDouble() }.register(registry)
        Gauge.builder("payment.executor.capacity", paymentExecutor) { queueCapacity.toDouble() }.register(registry)
        logger.info("Payment executor: workers=$workerCount, queue capacity=$queueCapacity, processing rate=$processingRate")
    }

    @PreDestroy
    fun stop() {
        paymentExecutor.shutdown()
        paymentScope.cancel()
    }

    fun processPayment(
        orderId: UUID,
        amount: Int,
        paymentId: UUID,
        deadline: Long,
    ): Long? {
        val createdAt = System.currentTimeMillis()
        val queuedPayments = paymentExecutor.queue.size + 1
        val processingBudget = ceil(queuedPayments * 1_000.0 / processingRate).toLong() + processingTimeMillis + PAYMENT_RESPONSE_MARGIN_MILLIS
        if (deadline - createdAt <= processingBudget) {
            deadlineRejectedCounter.increment()
            return null
        }

        try {
            paymentExecutor.execute {
                paymentScope.launch(start = CoroutineStart.UNDISPATCHED) {
                    try {
                        val transactionId = UUID.randomUUID()
                        val submittedAt = now()
                        paymentESService.create<Event<PaymentAggregate>> {
                            listOf(
                                it.create(paymentId, orderId, amount),
                                PaymentSubmittedEvent(
                                    paymentId,
                                    true,
                                    orderId,
                                    transactionId,
                                    submittedAt,
                                    Duration.ofMillis(submittedAt - createdAt),
                                ),
                            )
                        }

                        paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline, transactionId)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        logger.error("Payment $paymentId for order $orderId failed.", e)
                    } finally {
                        completedCounter.increment()
                    }
                }
            }
        } catch (e: RejectedExecutionException) {
            queueRejectedCounter.increment()
            return null
        }
        acceptedCounter.increment()
        return createdAt
    }
}
