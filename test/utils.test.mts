/// <reference types="node" />

import { describe, it, mock } from 'node:test'
import assert from 'node:assert/strict'
import { createRequire } from 'node:module'

const require = createRequire(import.meta.url)
const utilsPath = require.resolve('../dist/utils.js')
const { logger, sleep } = require('../dist/utils.js')

describe('utils', () => {
    describe('sleep', () => {
        it('resolves after the given number of seconds', async () => {
            const start = Date.now()
            await sleep(0.02)
            const elapsed = Date.now() - start
            assert.ok(elapsed >= 15, `expected >= 15ms, got ${elapsed}ms`)
        })
    })

    describe('logger', () => {
        it('logs messages at debug, info, warn, and error levels', () => {
            const debugMock = mock.method(console, 'debug', () => {})
            const infoMock = mock.method(console, 'info', () => {})
            const warnMock = mock.method(console, 'warn', () => {})
            const errorMock = mock.method(console, 'error', () => {})

            try {
                logger.debug('d-msg')
                logger.info('i-msg')
                logger.warn('w-msg')
                logger.error('e-msg')

                assert.equal(debugMock.mock.callCount(), 1)
                assert.equal(debugMock.mock.calls[0].arguments[1], 'DEBUG')
                assert.equal(debugMock.mock.calls[0].arguments[2], 'd-msg')

                assert.equal(infoMock.mock.callCount(), 1)
                assert.equal(infoMock.mock.calls[0].arguments[1], 'INFO ')
                assert.equal(infoMock.mock.calls[0].arguments[2], 'i-msg')

                assert.equal(warnMock.mock.callCount(), 1)
                assert.equal(warnMock.mock.calls[0].arguments[1], 'WARN ')
                assert.equal(warnMock.mock.calls[0].arguments[2], 'w-msg')

                assert.equal(errorMock.mock.callCount(), 1)
                assert.equal(errorMock.mock.calls[0].arguments[1], 'ERROR')
                assert.equal(errorMock.mock.calls[0].arguments[2], 'e-msg')
            } finally {
                debugMock.mock.restore()
                infoMock.mock.restore()
                warnMock.mock.restore()
                errorMock.mock.restore()
            }
        })

        it('respects LOG_LEVEL filtering and falls back to debug on invalid LOG_LEVEL', () => {
            const prevLevel = process.env.LOG_LEVEL
            const debugMock = mock.method(console, 'debug', () => {})
            const infoMock = mock.method(console, 'info', () => {})
            const warnMock = mock.method(console, 'warn', () => {})
            const errorMock = mock.method(console, 'error', () => {})

            try {
                // LOG_LEVEL = 'error' should suppress debug, info, warn
                process.env.LOG_LEVEL = 'error'
                delete require.cache[utilsPath]
                const errorLogger = require('../dist/utils.js').logger
                errorLogger.debug('no')
                errorLogger.info('no')
                errorLogger.warn('no')
                errorLogger.error('yes')

                assert.equal(debugMock.mock.callCount(), 0)
                assert.equal(infoMock.mock.callCount(), 0)
                assert.equal(warnMock.mock.callCount(), 0)
                assert.equal(errorMock.mock.callCount(), 1)

                // Invalid LOG_LEVEL should fall back to index 0 ('debug')
                process.env.LOG_LEVEL = 'invalid'
                delete require.cache[utilsPath]
                const fallbackLogger = require('../dist/utils.js').logger
                fallbackLogger.debug('yes')
                assert.equal(debugMock.mock.callCount(), 1)
            } finally {
                if (prevLevel === undefined) {
                    delete process.env.LOG_LEVEL
                } else {
                    process.env.LOG_LEVEL = prevLevel
                }
                delete require.cache[utilsPath]
                debugMock.mock.restore()
                infoMock.mock.restore()
                warnMock.mock.restore()
                errorMock.mock.restore()
            }
        })
    })
})
