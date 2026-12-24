import { type BulkWriterError, FieldValue, Timestamp } from '@google-cloud/firestore';
import {
    callRawUnaryRpc,
    connection,
    databasePath,
    documentPath,
    editions,
    expectRpcCode,
    rawFieldsWithTtl,
    type RawTimestamp,
    readData,
    readDataRef,
    writeData,
} from './utils';

interface RawRpcStatus {
    code?: number;
    message?: string;
}

interface RawWriteResult {
    updateTime?: RawTimestamp | null;
    transformResults?: Array<Record<string, unknown>>;
}

interface RawBatchWriteResponse {
    writeResults?: RawWriteResult[];
    status?: RawRpcStatus[];
}

describe.each(editions)('$description - BatchWrite raw GAPIC RPC', fs => {
    test('empty writes array returns empty status and writeResults', async () => {
        const db = databasePath(fs.firestore);
        const resp = await callRawUnaryRpc<Record<string, unknown>, RawBatchWriteResponse>(fs.firestore, 'batchWrite', {
            database: db,
            writes: [],
        });
        expect(resp.status ?? []).toEqual([]);
        expect(resp.writeResults ?? []).toEqual([]);
    });

    test('duplicate document writes fail the entire RPC with 3 INVALID_ARGUMENT without executing sibling writes', async () => {
        const db = databasePath(fs.firestore);
        const existingRef = fs.collection.doc();
        const siblingRef = fs.collection.doc();
        await existingRef.set(writeData({ v: 1 }));

        const existingPath = documentPath(fs.firestore, existingRef);
        const siblingPath = documentPath(fs.firestore, siblingRef);

        const foreignPath = `projects/other-project/databases/${fs.firestore.databaseId}/documents/${siblingRef.path}`;
        const malformedPath = `${db}/documents/${fs.collection.path}`;

        const duplicateBatches: Array<{ label: string; writes: Array<Record<string, unknown>> }> = [
            {
                label: 'update + update',
                writes: [
                    { update: { name: siblingPath, fields: rawFieldsWithTtl({ v: { integerValue: '99' } }) } },
                    { update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '2' } }) } },
                    { update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '3' } }) } },
                ],
            },
            {
                label: 'masked update + masked update',
                writes: [
                    { update: { name: siblingPath, fields: rawFieldsWithTtl({ a: { integerValue: '99' } }) } },
                    {
                        update: { name: existingPath, fields: rawFieldsWithTtl({ a: { integerValue: '2' } }) },
                        updateMask: { fieldPaths: ['a', 'ttl'] },
                    },
                    {
                        update: { name: existingPath, fields: rawFieldsWithTtl({ b: { integerValue: '3' } }) },
                        updateMask: { fieldPaths: ['b', 'ttl'] },
                    },
                ],
            },
            {
                label: 'update + delete',
                writes: [
                    { update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '2' } }) } },
                    { delete: existingPath },
                    { update: { name: siblingPath, fields: rawFieldsWithTtl({ v: { integerValue: '99' } }) } },
                ],
            },
            {
                label: 'delete + delete',
                writes: [
                    { update: { name: siblingPath, fields: rawFieldsWithTtl({ v: { integerValue: '99' } }) } },
                    { delete: existingPath },
                    { delete: existingPath },
                ],
            },
            {
                label: 'update + transform',
                writes: [
                    { update: { name: siblingPath, fields: rawFieldsWithTtl({ v: { integerValue: '99' } }) } },
                    { update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '2' } }) } },
                    {
                        transform: {
                            document: existingPath,
                            fieldTransforms: [{ fieldPath: 'ts', setToServerValue: 'REQUEST_TIME' }],
                        },
                    },
                ],
            },
            {
                label: 'transform + transform',
                writes: [
                    { update: { name: siblingPath, fields: rawFieldsWithTtl({ v: { integerValue: '99' } }) } },
                    {
                        transform: {
                            document: existingPath,
                            fieldTransforms: [{ fieldPath: 'ts1', setToServerValue: 'REQUEST_TIME' }],
                        },
                    },
                    {
                        transform: {
                            document: existingPath,
                            fieldTransforms: [{ fieldPath: 'ts2', setToServerValue: 'REQUEST_TIME' }],
                        },
                    },
                ],
            },
            {
                label: 'malformed before duplicates',
                writes: [
                    { update: { name: malformedPath, fields: rawFieldsWithTtl({ v: { integerValue: '1' } }) } },
                    { update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '2' } }) } },
                    { update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '3' } }) } },
                    { update: { name: siblingPath, fields: rawFieldsWithTtl({ v: { integerValue: '99' } }) } },
                ],
            },
            {
                label: 'duplicates before malformed',
                writes: [
                    { update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '2' } }) } },
                    { update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '3' } }) } },
                    { update: { name: malformedPath, fields: rawFieldsWithTtl({ v: { integerValue: '1' } }) } },
                ],
            },
            {
                label: 'cross-db before duplicates',
                writes: [
                    { update: { name: foreignPath, fields: rawFieldsWithTtl({ v: { integerValue: '1' } }) } },
                    { update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '2' } }) } },
                    { update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '3' } }) } },
                    { update: { name: siblingPath, fields: rawFieldsWithTtl({ v: { integerValue: '99' } }) } },
                ],
            },
            {
                label: 'duplicates before cross-db',
                writes: [
                    { update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '2' } }) } },
                    { update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '3' } }) } },
                    { update: { name: foreignPath, fields: rawFieldsWithTtl({ v: { integerValue: '1' } }) } },
                ],
            },
        ];

        for (const { label, writes } of duplicateBatches) {
            await expectRpcCode(
                () =>
                    callRawUnaryRpc(fs.firestore, 'batchWrite', {
                        database: db,
                        writes,
                    }),
                3,
                `batchWrite duplicate (${label})`,
            );
        }

        expect(await siblingRef.get()).toHaveProperty('exists', false);
        expect(readData((await existingRef.get()).data())).toEqual({ v: 1 });
    });

    test('mixed distinct writes report independent per-write statuses without aborting siblings', async () => {
        const db = databasePath(fs.firestore);
        const createRef = fs.collection.doc();
        const conflictRef = fs.collection.doc();
        const deleteRef = fs.collection.doc();
        const missingRef = fs.collection.doc();

        await conflictRef.set(writeData({ v: 1 }));
        await deleteRef.set(writeData({ v: 7 }));

        const resp = await callRawUnaryRpc<Record<string, unknown>, RawBatchWriteResponse>(fs.firestore, 'batchWrite', {
            database: db,
            writes: [
                {
                    update: {
                        name: documentPath(fs.firestore, createRef),
                        fields: rawFieldsWithTtl({ v: { integerValue: '10' } }),
                    },
                    updateTransforms: [{ fieldPath: 'cnt', increment: { integerValue: '1' } }],
                    currentDocument: { exists: false },
                },
                {
                    update: {
                        name: documentPath(fs.firestore, conflictRef),
                        fields: rawFieldsWithTtl({ v: { integerValue: '20' } }),
                    },
                    currentDocument: { exists: false },
                },
                {
                    delete: documentPath(fs.firestore, deleteRef),
                    currentDocument: { exists: true },
                },
                {
                    update: {
                        name: documentPath(fs.firestore, missingRef),
                        fields: rawFieldsWithTtl({ v: { integerValue: '30' } }),
                    },
                    currentDocument: { exists: true },
                },
            ],
        });

        expect(resp.status).toHaveLength(4);
        expect(resp.writeResults).toHaveLength(4);

        expect(resp.status?.[0]?.code ?? 0).toBe(0);
        expect(resp.writeResults?.[0]?.updateTime).toBeDefined();
        expect(resp.writeResults?.[0]?.transformResults).toMatchObject([{ integerValue: '1' }]);

        expect(resp.status?.[1]?.code).toBe(6); // 6 ALREADY_EXISTS
        expect(resp.writeResults?.[1]?.updateTime ?? null).toBeNull();

        expect(resp.status?.[2]?.code ?? 0).toBe(0);
        expect(resp.writeResults?.[2]?.updateTime ?? null).toBeNull();

        expect(resp.status?.[3]?.code).toBe(5); // 5 NOT_FOUND
        expect(resp.writeResults?.[3]?.updateTime ?? null).toBeNull();

        expect(await readDataRef(createRef)).toEqual({ v: 10, cnt: 1 });
        expect(await readDataRef(conflictRef)).toEqual({ v: 1 });
        expect(await deleteRef.get()).toHaveProperty('exists', false);
        expect(await missingRef.get()).toHaveProperty('exists', false);
    });

    test('malformed, cross-database, invalid-timestamp, reserved-field, and invalid-mask writes reject entire RPC with 3 INVALID_ARGUMENT', async () => {
        const db = databasePath(fs.firestore);
        const okRef = fs.collection.doc();
        const crossDbOkRef = fs.collection.doc();
        const otherTargetRef = fs.collection.doc();
        const foreignDbPath = `projects/other-project/databases/${fs.firestore.databaseId}/documents/${okRef.path}`;
        const malformedCollectionPath = `${db}/documents/${fs.collection.path}`;
        const reservedSegmentPath = `${db}/documents/${fs.collection.path}/__bad__`;

        const crossDbWrites = [
            { update: { name: documentPath(fs.firestore, crossDbOkRef), fields: rawFieldsWithTtl({ ok: { booleanValue: true } }) } },
            { update: { name: foreignDbPath, fields: rawFieldsWithTtl({ bad: { booleanValue: true } }) } },
        ];
        if (connection === 'JAVA EMULATOR') {
            // Java emulator non-conformance: accepts cross-database writes inside BatchWrite
            // with per-write status 0 instead of rejecting the entire RPC with 3 INVALID_ARGUMENT
            // like Cloud Firestore and the Rust emulator.
            const resp = await callRawUnaryRpc<Record<string, unknown>, RawBatchWriteResponse>(fs.firestore, 'batchWrite', {
                database: db,
                writes: crossDbWrites,
            });
            expect(resp.status?.map(s => s.code ?? 0)).toEqual([0, 0]);
            expect(await crossDbOkRef.get()).toHaveProperty('exists', true);
        } else {
            await expectRpcCode(
                () =>
                    callRawUnaryRpc(fs.firestore, 'batchWrite', {
                        database: db,
                        writes: crossDbWrites,
                    }),
                3,
                'batchWrite structural (cross-database write)',
            );
            expect(await crossDbOkRef.get()).toHaveProperty('exists', false);
        }

        const invalidBatches: Array<{ label: string; writes: Array<Record<string, unknown>> }> = [
            {
                label: 'malformed collection-only path',
                writes: [
                    { update: { name: documentPath(fs.firestore, okRef), fields: rawFieldsWithTtl({ ok: { booleanValue: true } }) } },
                    { update: { name: malformedCollectionPath, fields: rawFieldsWithTtl({ bad: { booleanValue: true } }) } },
                ],
            },
            {
                label: 'reserved document segment',
                writes: [
                    { update: { name: documentPath(fs.firestore, okRef), fields: rawFieldsWithTtl({ ok: { booleanValue: true } }) } },
                    { update: { name: reservedSegmentPath, fields: rawFieldsWithTtl({ bad: { booleanValue: true } }) } },
                ],
            },
            {
                label: 'invalid precondition updateTime timestamp',
                writes: [
                    { update: { name: documentPath(fs.firestore, okRef), fields: rawFieldsWithTtl({ ok: { booleanValue: true } }) } },
                    {
                        update: {
                            name: documentPath(fs.firestore, otherTargetRef),
                            fields: rawFieldsWithTtl({ bad: { booleanValue: true } }),
                        },
                        currentDocument: { updateTime: { seconds: -62_135_596_801, nanos: 0 } },
                    },
                ],
            },
            {
                label: 'invalid document-field TimestampValue',
                writes: [
                    { update: { name: documentPath(fs.firestore, okRef), fields: rawFieldsWithTtl({ ok: { booleanValue: true } }) } },
                    {
                        update: {
                            name: documentPath(fs.firestore, otherTargetRef),
                            fields: rawFieldsWithTtl({ ts: { timestampValue: { seconds: '-62135596801', nanos: 0 } } }),
                        },
                    },
                ],
            },
            {
                label: 'reserved field name',
                writes: [
                    { update: { name: documentPath(fs.firestore, okRef), fields: rawFieldsWithTtl({ ok: { booleanValue: true } }) } },
                    {
                        update: {
                            name: documentPath(fs.firestore, otherTargetRef),
                            fields: rawFieldsWithTtl({ __reserved__: { integerValue: '1' } }),
                        },
                    },
                ],
            },
            {
                label: 'invalid updateMask reserved segment (emb.__type__)',
                writes: [
                    { update: { name: documentPath(fs.firestore, okRef), fields: rawFieldsWithTtl({ ok: { booleanValue: true } }) } },
                    {
                        update: {
                            name: documentPath(fs.firestore, otherTargetRef),
                            fields: rawFieldsWithTtl({ x: { integerValue: '1' } }),
                        },
                        updateMask: { fieldPaths: ['emb.__type__'] },
                    },
                ],
            },
        ];

        for (const { label, writes } of invalidBatches) {
            await expectRpcCode(
                () =>
                    callRawUnaryRpc(fs.firestore, 'batchWrite', {
                        database: db,
                        writes,
                    }),
                3,
                `batchWrite structural (${label})`,
            );
        }

        expect(await okRef.get()).toHaveProperty('exists', false);
        expect(await otherTargetRef.get()).toHaveProperty('exists', false);
    });
});

describe.each(editions)('$description - BulkWriter', fs => {
    test('supports create, set (overwrite and merge), update, delete, and onWriteResult', async () => {
        const dCreate = fs.collection.doc();
        const dSet = fs.collection.doc();
        const dMerge = fs.collection.doc();
        const dUpdate = fs.collection.doc();
        const dDelete = fs.collection.doc();

        await dMerge.set(writeData({ keep: 'yes', overwrite: 'old' }));
        await dUpdate.set(writeData({ count: 2, label: 'init' }));
        await dDelete.set(writeData({ doomed: true }));

        const writer = fs.firestore.bulkWriter({ throttling: false });
        try {
            const resultPaths: string[] = [];
            writer.onWriteResult((ref, result) => {
                resultPaths.push(ref.path);
                expect(result.writeTime).toBeInstanceOf(Timestamp);
            });

            const writes = Promise.all([
                writer.create(dCreate, writeData({ kind: 'created' })),
                writer.set(dSet, writeData({ kind: 'set' })),
                writer.set(dMerge, writeData({ overwrite: 'new', added: true }), { merge: true }),
                writer.update(dUpdate, {
                    count: FieldValue.increment(3),
                    touched: FieldValue.serverTimestamp(),
                }),
                writer.delete(dDelete),
            ]);

            await writer.close();
            await writes;

            expect(resultPaths).toHaveLength(5);
            expect(resultPaths.slice().sort()).toEqual([dCreate.path, dSet.path, dMerge.path, dUpdate.path, dDelete.path].sort());
            expect(await readDataRef(dCreate)).toEqual({ kind: 'created' });
            expect(await readDataRef(dSet)).toEqual({ kind: 'set' });
            expect(await readDataRef(dMerge)).toEqual({ keep: 'yes', overwrite: 'new', added: true });
            expect(await readDataRef(dUpdate)).toEqual({
                count: 5,
                label: 'init',
                touched: expect.any(Timestamp),
            });
            expect(await dDelete.get()).toHaveProperty('exists', false);
        } finally {
            await writer.close().catch(() => undefined);
        }
    });

    test('splits multiple writes to the same document across batches cleanly', async () => {
        const writer = fs.firestore.bulkWriter({ throttling: false });
        const docRef = fs.collection.doc();
        try {
            // Enqueue sequential transitions separated by flush(), plus same-tick repeated writes
            // that BulkWriter splits into separate BatchWrite RPCs instead of triggering duplicate-doc errors.
            const pCreate = writer.create(docRef, writeData({ step: 1, tag: 'init' }));
            await writer.flush();
            await pCreate;

            const pUpdate = writer.update(docRef, { step: 2, extra: 'updated' });
            await writer.flush();
            await pUpdate;

            const pSameTickA = writer.set(docRef, writeData({ step: 3, tag: 'burst' }), { merge: true });
            const pSameTickB = writer.set(docRef, writeData({ extra: 'burst-merged' }), { merge: true });
            await writer.flush();
            await Promise.all([pSameTickA, pSameTickB]);

            expect(await readDataRef(docRef)).toEqual({ step: 3, tag: 'burst', extra: 'burst-merged' });

            const pDelete = writer.delete(docRef);
            await writer.close();
            await pDelete;

            expect(await docRef.get()).toHaveProperty('exists', false);
            expect(() => writer.set(docRef, writeData({ afterClose: true }))).toThrow('BulkWriter has already been closed.');
        } finally {
            await writer.close().catch(() => undefined);
        }
    });

    test('onWriteError retries selectively and surfaces BulkWriterError without aborting sibling writes', async () => {
        const existingRef = fs.collection.doc();
        const siblingRef = fs.collection.doc();
        await existingRef.set(writeData({ original: true }));

        const writer = fs.firestore.bulkWriter({ throttling: false });
        try {
            const seenErrors: Array<{ code: number; opType: string; path: string; attempts: number }> = [];
            writer.onWriteError(err => {
                seenErrors.push({
                    code: err.code,
                    opType: err.operationType,
                    path: err.documentRef.path,
                    attempts: err.failedAttempts,
                });
                return err.failedAttempts < 2;
            });

            const failPromise = writer.create(existingRef, writeData({ original: false }));
            const okPromise = writer.set(siblingRef, writeData({ sibling: 'ok' }));

            await writer.close();

            await expect(okPromise).resolves.toBeDefined();
            let caught: unknown;
            try {
                await failPromise;
            } catch (err: unknown) {
                caught = err;
            }

            expect(caught).toBeInstanceOf(Error);
            const bwErr = caught as BulkWriterError;
            expect(bwErr.code).toBe(6);
            expect(bwErr.operationType).toBe('create');
            expect(bwErr.documentRef.path).toBe(existingRef.path);
            expect(bwErr.failedAttempts).toBe(2);

            expect(seenErrors).toEqual([
                { code: 6, opType: 'create', path: existingRef.path, attempts: 1 },
                { code: 6, opType: 'create', path: existingRef.path, attempts: 2 },
            ]);
            expect(await readDataRef(existingRef)).toEqual({ original: true });
            expect(await readDataRef(siblingRef)).toEqual({ sibling: 'ok' });
        } finally {
            await writer.close().catch(() => undefined);
        }
    });

    test('executes >20 concurrent writes across multiple parallel BulkWriter batches', async () => {
        // `@google-cloud/firestore`'s BulkWriter defaults to 20 operations per BatchWrite RPC
        // (`DEFAULT_MAXIMUM_BATCH_SIZE = 20`), so 45 writes span 3 parallel batches.
        const writer = fs.firestore.bulkWriter({ throttling: false });
        try {
            const count = 45;
            const refs = Array.from({ length: count }, () => fs.collection.doc());

            const promises = refs.map((ref, idx) => writer.set(ref, writeData({ idx })));
            await writer.close();
            await Promise.all(promises);

            const snaps = await fs.firestore.getAll(...refs);
            expect(snaps).toHaveLength(count);
            for (let i = 0; i < count; ++i) {
                expect(snaps[i]?.exists).toBeTrue();
                expect(readData(snaps[i]?.data())).toEqual({ idx: i });
            }
        } finally {
            await writer.close().catch(() => undefined);
        }
    });
});
