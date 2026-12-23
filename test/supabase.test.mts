import { describe, it, mock } from 'node:test'
import assert from 'node:assert/strict'
import { createRequire } from 'node:module'

const require = createRequire(import.meta.url)
const Module = require('node:module')
const { SupabaseMessageBus, RabbitMqMessageBus } = require('../dist/index.js')

describe('index exports', () => {
    it('exports RabbitMqMessageBus and SupabaseMessageBus', () => {
        assert.equal(typeof RabbitMqMessageBus, 'function')
        assert.equal(typeof SupabaseMessageBus, 'function')
        assert.equal(typeof SupabaseMessageBus.create, 'function')
    })
})

describe('SupabaseMessageBus', () => {
    describe('create and close', () => {
        it('creates an instance via SupabaseMessageBus.create and closes cleanly', async () => {
            const bus = await SupabaseMessageBus.create(
                'https://example.supabase.co',
                'test-key',
                { messageTimeoutSecods: 120 }
            )
            assert.ok(bus instanceof SupabaseMessageBus)
            await bus.close()
        })

        it('throws helpful error when @supabase/supabase-js cannot be loaded', async () => {
            const origLoad = Module._load
            Module._load = function (request: string, ...rest: any[]) {
                if (request === '@supabase/supabase-js') {
                    throw new Error('Cannot find module')
                }
                return origLoad.call(this, request, ...rest)
            }
            try {
                await assert.rejects(
                    () =>
                        SupabaseMessageBus.create(
                            'https://example.supabase.co',
                            'test-key'
                        ),
                    /Supabase support requires @supabase\/supabase-js/
                )
            } finally {
                Module._load = origLoad
            }
        })

        it('supports plain CommonJS module export without __esModule', async () => {
            const origLoad = Module._load
            const fakeMod = {}
            Object.defineProperty(fakeMod, 'createClient', {
                enumerable: true,
                get: () => () => ({ rpc: async () => ({ error: null }) }),
            })
            Module._load = function (request: string, ...rest: any[]) {
                if (request === '@supabase/supabase-js') {
                    return fakeMod
                }
                return origLoad.call(this, request, ...rest)
            }
            try {
                const bus = await SupabaseMessageBus.create(
                    'https://example.supabase.co',
                    'test-key'
                )
                assert.ok(bus instanceof SupabaseMessageBus)
            } finally {
                Module._load = origLoad
            }
        })
    })

    describe('publish', () => {
        it('sends message via pgmq_public rpc("send")', async () => {
            const rpc = mock.fn(async () => ({ error: null }))
            const bus = new SupabaseMessageBus({ rpc })

            await bus.publish('my_queue', Buffer.from('hello world'))

            assert.equal(rpc.mock.callCount(), 1)
            assert.deepEqual(rpc.mock.calls[0].arguments, [
                'send',
                {
                    queue_name: 'my_queue',
                    message: { b: 'hello world' },
                },
            ])
        })

        it('throws when rpc("send") returns an error', async () => {
            const rpc = mock.fn(async () => ({
                error: { message: 'queue not found' },
            }))
            const bus = new SupabaseMessageBus({ rpc })

            await assert.rejects(
                () => bus.publish('missing_queue', Buffer.from('x')),
                /queue not found/
            )
        })
    })

    describe('on, on2, and startConsuming', () => {
        it('returns immediately when no subscribers are registered', async () => {
            const rpc = mock.fn(async () => ({ error: null, data: [] }))
            const bus = new SupabaseMessageBus({ rpc })
            await bus.startConsuming()
            assert.equal(rpc.mock.callCount(), 0)
        })

        it('reads messages, delivers payload, and supports ack, nack, and retry', async () => {
            const rpcCalls: Array<{ fn: string; params: any }> = []
            let readCount = 0

            const rpc = mock.fn(async (fn: string, params: any) => {
                rpcCalls.push({ fn, params })
                if (fn === 'read') {
                    readCount++
                    if (readCount === 1) {
                        return {
                            error: null,
                            data: [
                                { msg_id: 1, message: { b: 'msg-ack' } },
                                { msg_id: 2, message: { b: 'msg-nack' } },
                                {
                                    msg_id: 3,
                                    message: {
                                        b: 'msg-retry',
                                        h: { 'x-retry-count': 1 },
                                    },
                                },
                                {
                                    msg_id: 4,
                                    message: {
                                        b: 'msg-retry-defaults',
                                    },
                                },
                                {
                                    msg_id: 5,
                                    message: {
                                        b: 'msg-retry-no-ack',
                                        h: {
                                            'x-retry-count': 1,
                                            'x-max-retries': 3,
                                        },
                                    },
                                },
                            ],
                        }
                    }
                    if (readCount === 2) {
                        // Non-array data should be skipped via continue
                        return { error: null, data: null }
                    }
                    if (readCount === 3) {
                        // Empty array without noMessageCallback -> sleeps checkIntervalSeconds
                        return { error: null, data: [] }
                    }
                    // Trigger loop exit via error on fourth read
                    return { error: { message: 'done' }, data: null }
                }
                return { error: null }
            })

            const received: string[] = []
            const errMock = mock.method(console, 'error', () => {})
            const warnMock = mock.method(console, 'warn', () => {})

            try {
                const bus = new SupabaseMessageBus(
                    { rpc },
                    { messageTimeoutSecods: 300 }
                )
                bus.on(
                    'tasks',
                    'ignored-group',
                    async (confirm: any, msg: Buffer) => {
                        const text = msg.toString()
                        received.push(text)
                        if (text === 'msg-ack') {
                            await confirm.ack()
                        } else if (text === 'msg-nack') {
                            await confirm.nack()
                        } else if (text === 'msg-retry') {
                            await confirm.retry({
                                delay: 2500,
                                maxRetries: 5,
                                ack: true,
                            })
                        } else if (text === 'msg-retry-defaults') {
                            await confirm.retry()
                        } else if (text === 'msg-retry-no-ack') {
                            await confirm.retry({ ack: false })
                        }
                    },
                    { workers: 0, batchSize: 10, checkIntervalSeconds: 1 }
                )

                await bus.startConsuming()

                // Trigger SIGINT shutdown handler
                process.emit('SIGINT')
                await new Promise((r) => setTimeout(r, 10))

                assert.deepEqual(received, [
                    'msg-ack',
                    'msg-nack',
                    'msg-retry',
                    'msg-retry-defaults',
                    'msg-retry-no-ack',
                ])

                // Verify read parameters (workers clamped to 1, sleep_seconds = 300, n = 10)
                const firstRead = rpcCalls.find((c) => c.fn === 'read')
                assert.deepEqual(firstRead?.params, {
                    queue_name: 'tasks',
                    sleep_seconds: 300,
                    n: 10,
                })

                // Verify delete for msg 1, msg 3, and msg 4 (ack: true)
                const deletes = rpcCalls.filter((c) => c.fn === 'delete')
                assert.deepEqual(
                    deletes.map((d) => d.params),
                    [
                        { queue_name: 'tasks', message_id: 1 },
                        { queue_name: 'tasks', message_id: 3 },
                        { queue_name: 'tasks', message_id: 4 },
                    ]
                )

                // Verify archive for msg 2
                const archives = rpcCalls.filter((c) => c.fn === 'archive')
                assert.deepEqual(
                    archives.map((a) => a.params),
                    [{ queue_name: 'tasks', message_id: 2 }]
                )

                // Verify send for retry of msg 3, 4, 5
                const sends = rpcCalls.filter((c) => c.fn === 'send')
                assert.equal(sends.length, 3)
                assert.deepEqual(sends[0].params, {
                    queue_name: 'tasks',
                    message: {
                        h: { 'x-retry-count': 2, 'x-max-retries': 5 },
                        b: 'msg-retry',
                    },
                    sleep_seconds: 3, // Math.ceil(2500 / 1000)
                })
            } finally {
                errMock.mock.restore()
                warnMock.mock.restore()
            }
        })

        it('breaks out of run loop when breaker is set via stop()', async () => {
            let readCalls = 0
            const bus = new SupabaseMessageBus({
                rpc: async (fn: string) => {
                    if (fn === 'read') {
                        readCalls++
                        if (readCalls === 1) {
                            await Promise.all(
                                (bus as any)._consumers.map((c: any) =>
                                    c.stop()
                                )
                            )
                            return { error: null, data: null }
                        }
                    }
                    return { error: null }
                },
            })
            bus.on('tasks', 'grp', async () => {})
            await bus.startConsuming()
            assert.equal(readCalls, 1)
        })

        it('archives expired messages without invoking callback and invokes noMessageCallback on empty batch', async () => {
            const rpcCalls: Array<{ fn: string; params: any }> = []
            let readCount = 0

            const rpc = mock.fn(async (fn: string, params: any) => {
                rpcCalls.push({ fn, params })
                if (fn === 'read') {
                    readCount++
                    if (readCount === 1) {
                        return {
                            error: null,
                            data: [
                                {
                                    msg_id: 99,
                                    message: {
                                        b: 'expired-msg',
                                        h: {
                                            'x-retry-count': 4,
                                            'x-max-retries': 3,
                                        },
                                    },
                                },
                            ],
                        }
                    }
                    return { error: null, data: [] }
                }
                return { error: null }
            })

            let callbackCalls = 0
            let noMessageCalls = 0
            const errMock = mock.method(console, 'error', () => {})

            try {
                const bus = new SupabaseMessageBus({ rpc })
                bus.on2(
                    'tasks',
                    'grp',
                    async () => {
                        callbackCalls++
                    },
                    {
                        noMessageCallback: async () => {
                            noMessageCalls++
                            if (noMessageCalls >= 2) {
                                throw new Error('stop-loop')
                            }
                        },
                    }
                )

                await bus.startConsuming()

                assert.equal(callbackCalls, 0)
                assert.equal(noMessageCalls, 2)
                const archives = rpcCalls.filter((c) => c.fn === 'archive')
                assert.deepEqual(
                    archives.map((a) => a.params),
                    [{ queue_name: 'tasks', message_id: 99 }]
                )
            } finally {
                errMock.mock.restore()
            }
        })

        it('nacks message when retry send fails and ack is true, and skips nack when ack is false', async () => {
            const rpcCalls: Array<{ fn: string; params: any }> = []
            let readCount = 0

            const rpc = mock.fn(async (fn: string, params: any) => {
                rpcCalls.push({ fn, params })
                if (fn === 'read') {
                    readCount++
                    if (readCount === 1) {
                        return {
                            error: null,
                            data: [
                                { msg_id: 7, message: { b: 'fail-retry' } },
                                { msg_id: 8, message: { b: 'fail-retry-no-ack' } },
                            ],
                        }
                    }
                    return { error: { message: 'stop' }, data: null }
                }
                if (fn === 'send') {
                    return { error: { message: 'send failed' } }
                }
                return { error: null }
            })

            const errMock = mock.method(console, 'error', () => {})
            try {
                const bus = new SupabaseMessageBus({ rpc })
                bus.on('tasks', 'grp', async (confirm: any, msg: Buffer) => {
                    if (msg.toString() === 'fail-retry') {
                        await confirm.retry({ ack: true })
                    } else {
                        await confirm.retry({ ack: false })
                    }
                })

                await bus.startConsuming()

                const archives = rpcCalls.filter((c) => c.fn === 'archive')
                assert.deepEqual(
                    archives.map((a) => a.params),
                    [{ queue_name: 'tasks', message_id: 7 }]
                )
            } finally {
                errMock.mock.restore()
            }
        })

        it('throws from ack and nack when rpc returns an error', async () => {
            const rpc = mock.fn(async (fn: string) => {
                if (fn === 'read') {
                    return {
                        error: null,
                        data: [{ msg_id: 5, message: { b: 'err-confirm' } }],
                    }
                }
                return { error: { message: `${fn} failed` } }
            })

            const errors: string[] = []
            const errMock = mock.method(console, 'error', () => {})
            try {
                const bus = new SupabaseMessageBus({ rpc })
                bus.on('tasks', 'grp', async (confirm: any) => {
                    await assert.rejects(() => confirm.ack(), /delete failed/)
                    await assert.rejects(() => confirm.nack(), /archive failed/)
                    errors.push('checked')
                    throw new Error('stop-loop')
                })

                await bus.startConsuming()
                assert.deepEqual(errors, ['checked'])
            } finally {
                errMock.mock.restore()
            }
        })
    })
})
