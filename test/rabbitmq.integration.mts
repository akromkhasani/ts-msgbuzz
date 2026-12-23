import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { createRequire } from 'node:module'
import { it } from 'node:test'

const require = createRequire(import.meta.url)
const { RabbitMqMessageBus } = require('../dist/rabbitmq.js')

function getRabbitMqUrl(): string {
    if (process.env.RABBITMQ_URL) {
        return process.env.RABBITMQ_URL
    }

    const user = encodeURIComponent(process.env.RABBITMQ_USER ?? 'guest')
    const password = encodeURIComponent(process.env.RABBITMQ_PASS ?? 'guest')
    const port = process.env.RABBITMQ_PORT ?? '55672'
    return `amqp://${user}:${password}@127.0.0.1:${port}/`
}

function waitForMessage(
    description: string,
    timeoutMs = 5_000
): {
    received: Promise<string>
    resolve: (message: string) => void
} {
    let resolve!: (message: string) => void
    const received = new Promise<string>((onResolve, reject) => {
        resolve = onResolve
        const timeout = setTimeout(
            () => reject(new Error(`Timed out waiting for ${description}`)),
            timeoutMs
        )
        const originalResolve = resolve
        resolve = (message) => {
            clearTimeout(timeout)
            originalResolve(message)
        }
    })
    return { received, resolve }
}

function addBusCleanup(
    t: { after: (callback: () => Promise<void>) => void },
    bus: any
): void {
    const previousSigintHandlers = new Set(process.listeners('SIGINT'))
    const previousSigtermHandlers = new Set(process.listeners('SIGTERM'))

    t.after(async () => {
        const addedHandlers = new Set([
            ...process
                .listeners('SIGINT')
                .filter((handler) => !previousSigintHandlers.has(handler)),
            ...process
                .listeners('SIGTERM')
                .filter((handler) => !previousSigtermHandlers.has(handler)),
        ])

        for (const handler of addedHandlers) {
            process.removeListener('SIGINT', handler)
            process.removeListener('SIGTERM', handler)
        }

        await Promise.all(
            [...addedHandlers].map(async (handler) => {
                if (typeof handler === 'function') {
                    await handler()
                }
            })
        )
        await bus.close()
    })
}

it(
    'publishes a message to RabbitMQ and consumes and acknowledges it',
    { timeout: 10_000 },
    async (t) => {
        const bus = new RabbitMqMessageBus(getRabbitMqUrl())
        const topic = `integration-${randomUUID()}`
        const payload = 'real rabbitmq message'
        const { received, resolve } = waitForMessage('RabbitMQ message')

        addBusCleanup(t, bus)

        bus.on(
            topic,
            'integration-worker',
            async (confirm: any, message: any) => {
                resolve(message.toString())
                await confirm.ack()
            }
        )

        await bus.startConsuming()
        await bus.publish(topic, Buffer.from(payload))

        assert.equal(await received, payload)
    }
)

it(
    'delivers published messages to multiple consumer groups',
    { timeout: 10_000 },
    async (t) => {
        const url = getRabbitMqUrl()
        const topic = `integration-fanout-${randomUUID()}`
        const busA = new RabbitMqMessageBus(url)
        const busB = new RabbitMqMessageBus(url)
        const receivedA = waitForMessage('first consumer group')
        const receivedB = waitForMessage('second consumer group')

        addBusCleanup(t, busA)
        addBusCleanup(t, busB)

        busA.on(topic, 'group-a', async (confirm, message) => {
            receivedA.resolve(message.toString())
            await confirm.ack()
        })
        busB.on(topic, 'group-b', async (confirm, message) => {
            receivedB.resolve(message.toString())
            await confirm.ack()
        })

        await Promise.all([busA.startConsuming(), busB.startConsuming()])
        await busA.publish(topic, Buffer.from('fanout message'), {
            createExchange: true,
        })

        assert.deepEqual(
            await Promise.all([receivedA.received, receivedB.received]),
            ['fanout message', 'fanout message']
        )
    }
)

it(
    'delivers a message to only one consumer in the same group',
    { timeout: 10_000 },
    async (t) => {
        const url = getRabbitMqUrl()
        const topic = `integration-competing-${randomUUID()}`
        const busA = new RabbitMqMessageBus(url)
        const busB = new RabbitMqMessageBus(url)
        const received = waitForMessage('competing consumer')
        const consumers: string[] = []

        addBusCleanup(t, busA)
        addBusCleanup(t, busB)

        busA.on(topic, 'shared-group', async (confirm, message) => {
            consumers.push('consumer-a')
            received.resolve(message.toString())
            await confirm.ack()
        })
        busB.on(topic, 'shared-group', async (confirm, message) => {
            consumers.push('consumer-b')
            received.resolve(message.toString())
            await confirm.ack()
        })

        await Promise.all([busA.startConsuming(), busB.startConsuming()])
        await busA.publish(topic, Buffer.from('one delivery'))

        assert.equal(await received.received, 'one delivery')
        assert.equal(consumers.length, 1)
    }
)

it(
    'consumes higher-priority messages first',
    { timeout: 10_000 },
    async (t) => {
        const url = getRabbitMqUrl()
        const publisher = new RabbitMqMessageBus(url)
        const bus = new RabbitMqMessageBus(url)
        const topic = `integration-priority-${randomUUID()}`
        const received: string[] = []
        let resolve!: () => void
        let timeout!: ReturnType<typeof setTimeout>
        const allReceived = new Promise<void>((onResolve, reject) => {
            resolve = onResolve
            timeout = setTimeout(
                () => reject(new Error('Timed out waiting for prioritized messages')),
                5_000
            )
        })

        addBusCleanup(t, publisher)
        addBusCleanup(t, bus)
        bus.on(
            topic,
            'priority-worker',
            async (confirm, message) => {
                received.push(message.toString())
                await confirm.ack()
                if (received.length === 2) resolve()
            },
            { maxPriority: 10 }
        )

        await bus.startConsuming()
        await publisher.publish(topic, Buffer.from('high'), {
            priority: 10,
            createExchange: true,
        })
        await publisher.publish(topic, Buffer.from('low'), {
            priority: 1,
            createExchange: true,
        })
        await allReceived
        clearTimeout(timeout)

        assert.deepEqual(received, ['high', 'low'])
    }
)

it(
    'retries a rejected message and then acknowledges it',
    { timeout: 10_000 },
    async (t) => {
        const bus = new RabbitMqMessageBus(getRabbitMqUrl())
        const topic = `integration-retry-${randomUUID()}`
        let attempts = 0
        const { received, resolve } = waitForMessage('retried message')

        addBusCleanup(t, bus)
        bus.on(topic, 'retry-worker', async (confirm) => {
            attempts++
            if (attempts === 1) {
                await confirm.retry({ delay: 100, maxRetries: 2 })
                return
            }
            resolve('retried')
            await confirm.ack()
        })

        await bus.startConsuming()
        await bus.publish(topic, Buffer.from('retry me'))
        assert.equal(await received, 'retried')
        assert.equal(attempts, 2)
    }
)

it(
    'dead-letters a message after it exhausts its retries',
    { timeout: 10_000 },
    async (t) => {
        const url = getRabbitMqUrl()
        const bus = new RabbitMqMessageBus(url)
        const topic = `integration-retry-dlx-${randomUUID()}`
        const group = 'retry-limit-worker'
        const queueName = `${topic}.${group}__failed`
        let attempts = 0

        addBusCleanup(t, bus)
        bus.on(topic, group, async (confirm) => {
            attempts++
            await confirm.retry({ delay: 50, maxRetries: 1 })
        })

        await bus.startConsuming()
        await bus.publish(topic, Buffer.from('exhaust retries'))

        const amqp = require('amqplib')
        const connection = await amqp.connect(url)
        try {
            const channel = await connection.createChannel()
            await channel.assertQueue(queueName, { durable: true })

            let deadLetter: any
            for (let attempt = 0; attempt < 50 && !deadLetter; attempt++) {
                deadLetter = await channel.get(queueName, { noAck: true })
                if (!deadLetter) {
                    await new Promise((resolve) => setTimeout(resolve, 100))
                }
            }

            assert.ok(deadLetter, 'expected message in the dead-letter queue')
            assert.equal(deadLetter.content.toString(), 'exhaust retries')
            assert.equal(attempts, 1)
        } finally {
            await connection.close()
        }
    }
)

it(
    'nacks a message to the dead-letter queue',
    { timeout: 10_000 },
    async (t) => {
        const url = getRabbitMqUrl()
        const bus = new RabbitMqMessageBus(url)
        const topic = `integration-dlx-${randomUUID()}`
        const group = 'dlx-worker'
        const queueName = `${topic}.${group}__failed`
        const nackCompleted = waitForMessage('nack confirmation')

        addBusCleanup(t, bus)
        bus.on(topic, group, async (confirm) => {
            await confirm.nack()
            nackCompleted.resolve('nacked')
        })

        await bus.startConsuming()
        await bus.publish(topic, Buffer.from('dead letter me'))
        assert.equal(await nackCompleted.received, 'nacked')

        const amqp = require('amqplib')
        const connection = await amqp.connect(url)
        const channel = await connection.createChannel()
        await channel.assertQueue(queueName, { durable: true })

        let deadLetter: any
        for (let attempt = 0; attempt < 20 && !deadLetter; attempt++) {
            deadLetter = await channel.get(queueName, { noAck: true })
            if (!deadLetter) {
                await new Promise((resolve) => setTimeout(resolve, 100))
            }
        }
        await connection.close()

        assert.ok(deadLetter)
        assert.equal(deadLetter.content.toString(), 'dead letter me')
    }
)

