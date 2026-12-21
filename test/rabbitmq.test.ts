import { describe, it, mock, afterEach } from 'node:test'
import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import { createRequire } from 'node:module'

const require = createRequire(import.meta.url)
const amqp = require('amqplib')
const { RabbitMqMessageBus } = require('../dist/rabbitmq.js')

function createMockChannel() {
    const channel = {
        assertExchange: mock.fn(async () => ({})),
        assertQueue: mock.fn(async () => ({})),
        bindQueue: mock.fn(async () => ({})),
        publish: mock.fn(() => true),
        prefetch: mock.fn(async () => {}),
        consume: mock.fn(async () => ({ consumerTag: 'tag-1' })),
        get: mock.fn(async () => false),
        ack: mock.fn(() => {}),
        nack: mock.fn(() => {}),
        close: mock.fn(async () => {}),
    }
    return channel
}

function createMockConnection(channel = createMockChannel()) {
    const emitter = new EventEmitter()
    const conn = Object.assign(emitter, {
        createChannel: mock.fn(async () => channel),
        close: mock.fn(async () => {}),
    })
    return { conn, channel }
}

describe('RabbitMqMessageBus', () => {
    let connectMock: ReturnType<typeof mock.method>

    afterEach(() => {
        if (connectMock) {
            connectMock.mock.restore()
        }
    })

    describe('publish', () => {
        it('publishes a message with default options and closes the channel', async () => {
            const { conn, channel } = createMockConnection()
            connectMock = mock.method(amqp, 'connect', async () => conn)

            const bus = new RabbitMqMessageBus('amqp://localhost')
            const payload = Buffer.from('hello')
            await bus.publish('orders', payload)

            assert.equal(connectMock.mock.callCount(), 1)
            assert.equal(connectMock.mock.calls[0].arguments[0], 'amqp://localhost')
            assert.equal(channel.assertExchange.mock.callCount(), 0)
            assert.equal(channel.publish.mock.callCount(), 1)
            assert.deepEqual(channel.publish.mock.calls[0].arguments, [
                'orders',
                '',
                payload,
                { priority: 0, deliveryMode: 1 },
            ])
            assert.equal(channel.close.mock.callCount(), 1)
        })

        it('asserts exchange when createExchange is true and sets persistent/priority', async () => {
            const { conn, channel } = createMockConnection()
            connectMock = mock.method(amqp, 'connect', async () => conn)

            const bus = new RabbitMqMessageBus('amqp://localhost')
            const payload = Buffer.from('urgent')
            await bus.publish('orders', payload, {
                priority: 5,
                persistent: true,
                createExchange: true,
            })

            assert.equal(channel.assertExchange.mock.callCount(), 1)
            assert.deepEqual(channel.assertExchange.mock.calls[0].arguments, [
                'orders',
                'fanout',
                { durable: true },
            ])
            assert.deepEqual(channel.publish.mock.calls[0].arguments, [
                'orders',
                '',
                payload,
                { priority: 5, deliveryMode: 2 },
            ])
            assert.equal(channel.close.mock.callCount(), 1)
        })

        it('reuses connection across publishes and reconnects after close/error events', async () => {
            const first = createMockConnection()
            const second = createMockConnection()
            let call = 0
            connectMock = mock.method(amqp, 'connect', async () => {
                call++
                return call === 1 ? first.conn : second.conn
            })

            const bus = new RabbitMqMessageBus('amqp://localhost')
            await bus.publish('t1', Buffer.from('a'))
            await bus.publish('t2', Buffer.from('b'))
            assert.equal(connectMock.mock.callCount(), 1)

            // Simulate connection close event resetting _conn
            first.conn.emit('close')
            await bus.publish('t3', Buffer.from('c'))
            assert.equal(connectMock.mock.callCount(), 2)

            // Simulate connection error event resetting _conn
            const errMock = mock.method(console, 'error', () => {})
            try {
                second.conn.emit('error', new Error('boom'))
            } finally {
                errMock.mock.restore()
            }
            await bus.publish('t4', Buffer.from('d'))
            assert.equal(connectMock.mock.callCount(), 3)
        })

        it('closes channel and rethrows when publish fails', async () => {
            const { conn, channel } = createMockConnection()
            channel.publish = mock.fn(() => {
                throw new Error('publish failed')
            })
            connectMock = mock.method(amqp, 'connect', async () => conn)
            const errMock = mock.method(console, 'error', () => {})

            try {
                const bus = new RabbitMqMessageBus('amqp://localhost')
                await assert.rejects(
                    () => bus.publish('orders', Buffer.from('x')),
                    /publish failed/
                )
                assert.equal(channel.close.mock.callCount(), 1)
            } finally {
                errMock.mock.restore()
            }
        })

        it('rethrows when createChannel fails without closing null channel', async () => {
            const { conn } = createMockConnection()
            conn.createChannel = mock.fn(async () => {
                throw new Error('channel failed')
            })
            connectMock = mock.method(amqp, 'connect', async () => conn)
            const errMock = mock.method(console, 'error', () => {})

            try {
                const bus = new RabbitMqMessageBus('amqp://localhost')
                await assert.rejects(
                    () => bus.publish('orders', Buffer.from('x')),
                    /channel failed/
                )
            } finally {
                errMock.mock.restore()
            }
        })
    })

    describe('close', () => {
        it('closes active connection and is a no-op when not connected', async () => {
            const { conn } = createMockConnection()
            connectMock = mock.method(amqp, 'connect', async () => conn)

            const bus = new RabbitMqMessageBus('amqp://localhost')
            await bus.close() // no-op before connecting
            assert.equal(conn.close.mock.callCount(), 0)

            await bus.publish('orders', Buffer.from('a'))
            await bus.close()
            assert.equal(conn.close.mock.callCount(), 1)

            await bus.close() // no-op after already closed
            assert.equal(conn.close.mock.callCount(), 1)
        })
    })

    describe('on and startConsuming', () => {
        it('returns immediately when no subscribers are registered', async () => {
            connectMock = mock.method(amqp, 'connect', async () => {
                throw new Error('should not connect')
            })
            const bus = new RabbitMqMessageBus('amqp://localhost')
            await bus.startConsuming()
            assert.equal(connectMock.mock.callCount(), 0)
        })

        it('registers queues, binds exchanges, and delivers messages with ack/nack/retry', async () => {
            const { conn, channel } = createMockConnection()
            let consumeHandler: ((msg: any) => Promise<void>) | null = null
            channel.consume = mock.fn(async (_q: string, handler: any) => {
                consumeHandler = handler
                return { consumerTag: 'tag-1' }
            })
            connectMock = mock.method(amqp, 'connect', async () => conn)

            const received: Array<{ text: string; confirm: any }> = []
            const bus = new RabbitMqMessageBus('amqp://localhost')
            bus.on(
                'events',
                'worker-group',
                async (confirm: any, msg: Buffer) => {
                    received.push({ text: msg.toString(), confirm })
                },
                { workers: 1, maxPriority: 10 }
            )

            await bus.startConsuming()

            // Verify topology setup
            assert.equal(channel.assertExchange.mock.callCount(), 3)
            assert.deepEqual(channel.assertExchange.mock.calls[0].arguments, [
                'events.worker-group__failed',
                'direct',
                { durable: true },
            ])
            assert.deepEqual(channel.assertExchange.mock.calls[1].arguments, [
                'events',
                'fanout',
                { durable: true },
            ])
            assert.deepEqual(channel.assertExchange.mock.calls[2].arguments, [
                'events.worker-group__retry',
                'direct',
                { durable: true },
            ])

            assert.equal(channel.assertQueue.mock.callCount(), 3)
            assert.deepEqual(channel.assertQueue.mock.calls[1].arguments, [
                'events.worker-group',
                {
                    durable: true,
                    arguments: {
                        'x-dead-letter-exchange': 'events.worker-group__failed',
                        'x-dead-letter-routing-key': 'events.worker-group__failed',
                        'x-max-priority': 10,
                    },
                },
            ])

            assert.deepEqual(channel.prefetch.mock.calls[0].arguments, [1])
            assert.ok(consumeHandler)

            // Null message is ignored
            await consumeHandler!(null)
            assert.equal(received.length, 0)

            // Normal message -> ack
            const msg1 = {
                content: Buffer.from('msg-1'),
                fields: { deliveryTag: 1 },
                properties: { headers: {} },
            }
            await consumeHandler!(msg1)
            assert.equal(received.length, 1)
            assert.equal(received[0].text, 'msg-1')
            await received[0].confirm.ack()
            assert.equal(channel.ack.mock.callCount(), 1)
            assert.equal(channel.ack.mock.calls[0].arguments[0], msg1)

            // Normal message -> nack
            const msg2 = {
                content: Buffer.from('msg-2'),
                fields: { deliveryTag: 2 },
                properties: { headers: {} },
            }
            await consumeHandler!(msg2)
            await received[1].confirm.nack()
            assert.equal(channel.nack.mock.callCount(), 1)
            assert.deepEqual(channel.nack.mock.calls[0].arguments, [msg2, false, false])

            // Normal message -> retry with default options and with ack: false
            const msg3 = {
                content: Buffer.from('msg-3'),
                fields: { deliveryTag: 3 },
                properties: { headers: { 'x-custom': '1' } },
            }
            await consumeHandler!(msg3)
            await received[2].confirm.retry({ delay: 5000, maxRetries: 4, ack: true })
            assert.equal(channel.publish.mock.callCount(), 1)
            assert.deepEqual(channel.publish.mock.calls[0].arguments, [
                '',
                'events.worker-group__retry',
                msg3.content,
                {
                    expiration: '5000',
                    headers: { 'x-custom': '1', 'x-max-retries': 4 },
                },
            ])
            assert.equal(channel.ack.mock.callCount(), 2)

            // Retry with default args (no options object) and with ack: false
            const msg3b = {
                content: Buffer.from('msg-3b'),
                fields: { deliveryTag: 31 },
                properties: {}, // no headers property
            }
            await consumeHandler!(msg3b)
            await received[3].confirm.retry()
            assert.equal(channel.ack.mock.callCount(), 3)

            const msg3c = {
                content: Buffer.from('msg-3c'),
                fields: { deliveryTag: 32 },
                properties: {
                    headers: {
                        'x-max-retries': 3,
                        'x-death': [{ queue: 'other-queue', count: 5 }],
                    },
                },
            }
            await consumeHandler!(msg3c)
            await received[4].confirm.retry({ ack: false })
            assert.equal(channel.ack.mock.callCount(), 3) // not acked

            // Message with x-death present but no numeric x-max-retries -> not expired
            const msg3d = {
                content: Buffer.from('msg-3d'),
                fields: { deliveryTag: 33 },
                properties: {
                    headers: {
                        'x-death': [
                            { queue: 'events.worker-group__retry', count: 1 },
                        ],
                    },
                },
            }
            await consumeHandler!(msg3d)
            assert.equal(received.length, 6)

            // Trigger graceful shutdown handler registered by startConsuming
            const warnMock = mock.method(console, 'warn', () => {})
            try {
                process.emit('SIGINT')
                await new Promise((r) => setTimeout(r, 10))
                assert.equal(conn.close.mock.callCount(), 1)

                // Expired message (x-death count >= x-max-retries) -> auto-nack without calling callback
                const expiredMsg = {
                    content: Buffer.from('expired'),
                    fields: { deliveryTag: 4 },
                    properties: {
                        headers: {
                            'x-max-retries': 3,
                            'x-death': [
                                { queue: 'events.worker-group__retry', count: 3 },
                            ],
                        },
                    },
                }
                await consumeHandler!(expiredMsg)
                assert.equal(received.length, 6)
                assert.equal(channel.nack.mock.callCount(), 2)
                assert.deepEqual(channel.nack.mock.calls[1].arguments, [
                    expiredMsg,
                    false,
                    false,
                ])
            } finally {
                warnMock.mock.restore()
            }
        })

        it('handles retry publish failure when ack is false without nacking', async () => {
            const { conn, channel } = createMockConnection()
            let consumeHandler: ((msg: any) => Promise<void>) | null = null
            channel.consume = mock.fn(async (_q: string, handler: any) => {
                consumeHandler = handler
                return { consumerTag: 'tag-1' }
            })
            channel.publish = mock.fn(() => {
                throw new Error('retry publish failed')
            })
            connectMock = mock.method(amqp, 'connect', async () => conn)

            const errMock = mock.method(console, 'error', () => {})
            try {
                const bus = new RabbitMqMessageBus('amqp://localhost')
                bus.on('events', 'grp', async (confirm: any) => {
                    await confirm.retry({ ack: false })
                })
                await bus.startConsuming()

                const msg = {
                    content: Buffer.from('fail-retry-no-ack'),
                    fields: { deliveryTag: 11 },
                    properties: { headers: {} },
                }
                await consumeHandler!(msg)
                assert.equal(channel.nack.mock.callCount(), 0)
            } finally {
                errMock.mock.restore()
            }
        })

        it('catches connection errors in run() and calls stop()', async () => {
            connectMock = mock.method(amqp, 'connect', async () => {
                throw new Error('connect failed')
            })
            const errMock = mock.method(console, 'error', () => {})
            const infoMock = mock.method(console, 'info', () => {})
            try {
                const bus = new RabbitMqMessageBus('amqp://localhost')
                bus.on('events', 'grp', async () => {})
                await bus.startConsuming()
                assert.equal(errMock.mock.callCount(), 1)
                assert.equal(infoMock.mock.callCount(), 1) // 'Consumer stopped'
            } finally {
                errMock.mock.restore()
                infoMock.mock.restore()
            }
        })

        it('nacks message when retry publish throws and ack is true', async () => {
            const { conn, channel } = createMockConnection()
            let consumeHandler: ((msg: any) => Promise<void>) | null = null
            channel.consume = mock.fn(async (_q: string, handler: any) => {
                consumeHandler = handler
                return { consumerTag: 'tag-1' }
            })
            channel.publish = mock.fn(() => {
                throw new Error('retry publish failed')
            })
            connectMock = mock.method(amqp, 'connect', async () => conn)

            const errMock = mock.method(console, 'error', () => {})
            try {
                const bus = new RabbitMqMessageBus('amqp://localhost')
                bus.on('events', 'grp', async (confirm: any) => {
                    await confirm.retry({ ack: true })
                })
                await bus.startConsuming()

                const msg = {
                    content: Buffer.from('fail-retry'),
                    fields: { deliveryTag: 10 },
                    properties: { headers: {} },
                }
                await consumeHandler!(msg)
                assert.equal(channel.nack.mock.callCount(), 1)
                assert.deepEqual(channel.nack.mock.calls[0].arguments, [
                    msg,
                    false,
                    false,
                ])
            } finally {
                errMock.mock.restore()
            }
        })
    })

    describe('on2 and startConsuming (manual get)', () => {
        it('polls messages via channel.get, handles expired messages, and invokes noMessageCallback', async () => {
            const { conn, channel } = createMockConnection()
            const msg1 = {
                content: Buffer.from('polled-1'),
                fields: { deliveryTag: 1 },
                properties: { headers: {} },
            }
            const expiredMsg = {
                content: Buffer.from('polled-expired'),
                fields: { deliveryTag: 2 },
                properties: {
                    headers: {
                        'x-max-retries': 2,
                        'x-death': [{ queue: 'jobs.grp__retry', count: 2 }],
                    },
                },
            }

            let getCount = 0
            channel.get = mock.fn(async () => {
                getCount++
                if (getCount === 1) return msg1
                if (getCount === 2) return expiredMsg
                return false
            })
            connectMock = mock.method(amqp, 'connect', async () => conn)

            const received: string[] = []
            let noMsgCalls = 0
            const errMock = mock.method(console, 'error', () => {})
            const warnMock = mock.method(console, 'warn', () => {})

            try {
                const bus = new RabbitMqMessageBus('amqp://localhost')
                bus.on2(
                    'jobs',
                    'grp',
                    async (confirm: any, msg: Buffer) => {
                        received.push(msg.toString())
                        await confirm.ack()
                    },
                    {
                        noMessageCallback: async () => {
                            noMsgCalls++
                            if (noMsgCalls >= 2) {
                                // Break out of the infinite polling loop cleanly
                                throw new Error('stop-loop')
                            }
                        },
                    }
                )

                await bus.startConsuming()

                assert.deepEqual(received, ['polled-1'])
                assert.equal(channel.ack.mock.callCount(), 1)
                assert.equal(channel.nack.mock.callCount(), 1)
                assert.equal(noMsgCalls, 2)
                assert.equal(conn.close.mock.callCount(), 1)
            } finally {
                errMock.mock.restore()
                warnMock.mock.restore()
            }
        })

        it('sleeps when queue is empty and noMessageCallback is omitted', async () => {
            const { conn, channel } = createMockConnection()
            let getCount = 0
            channel.get = mock.fn(async () => {
                getCount++
                if (getCount === 1) return false
                throw new Error('stop-loop')
            })
            connectMock = mock.method(amqp, 'connect', async () => conn)

            const errMock = mock.method(console, 'error', () => {})
            try {
                const bus = new RabbitMqMessageBus('amqp://localhost')
                bus.on2('jobs', 'grp', async () => {})
                await bus.startConsuming()
                assert.equal(getCount, 2)
            } finally {
                errMock.mock.restore()
            }
        })
    })
})
