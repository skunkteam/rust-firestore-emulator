import { DocumentReference, Firestore, Timestamp } from '@google-cloud/firestore';
import { setTimeout as time } from 'timers/promises';
import {
    callRawUnaryRpc,
    connection,
    databasePath,
    documentPath,
    editions,
    rawFieldsWithTtl,
    type RawTimestamp,
    readData,
    writeData,
} from './utils';

interface BeginTransactionResponse {
    transaction: Uint8Array;
}

interface RawCommitResponse {
    commitTime?: RawTimestamp;
    writeResults?: Array<{
        updateTime?: RawTimestamp | null;
        transformResults?: Array<Record<string, unknown>>;
    }>;
}

function timestampToNs(ts: RawTimestamp | undefined): bigint {
    expect(ts).toBeDefined();
    const secs = ts?.seconds ?? 0;
    const secsBig = typeof secs === 'string' || typeof secs === 'number' ? BigInt(secs) : BigInt(secs.toString());
    return secsBig * 1_000_000_000n + BigInt(ts?.nanos ?? 0);
}

async function expectGrpcCode(promise: Promise<unknown>, expectedCode: number): Promise<void> {
    try {
        await promise;
    } catch (err: unknown) {
        const code = typeof err === 'object' && err !== null ? (err as { code?: unknown }).code : undefined;
        expect(code).toBe(expectedCode);
        return;
    }
    throw new Error(`Expected gRPC status code ${expectedCode}, but RPC succeeded`);
}

async function expectRollbackAfterCommit(promise: Promise<unknown>): Promise<void> {
    if (connection === 'JAVA EMULATOR') {
        // Java emulator non-conformance: accepts Rollback after a succeeded Commit instead of
        // rejecting with 10 ABORTED like Cloud Firestore and the Rust emulator.
        await promise;
        return;
    }
    await expectGrpcCode(promise, 10);
}

async function beginTxn(firestore: Firestore, options: Record<string, unknown>): Promise<Uint8Array> {
    const res = await callRawUnaryRpc<Record<string, unknown>, BeginTransactionResponse>(firestore, 'beginTransaction', {
        database: databasePath(firestore),
        options,
    });
    return res.transaction;
}

interface RawCreateDocumentResponse {
    name?: string;
    fields?: Record<string, Record<string, unknown>>;
    createTime?: RawTimestamp;
    updateTime?: RawTimestamp;
}

function collectionParentPath(firestore: Firestore, ref: { path: string }): string {
    const idx = ref.path.lastIndexOf('/');
    const prefix = idx === -1 ? '' : `/${ref.path.slice(0, idx)}`;
    return `${databasePath(firestore)}/documents${prefix}`;
}

function assertAutoIdDoc(res: RawCreateDocumentResponse, expectedParent: string, collectionId: string): string {
    expect(res.name).toBeDefined();
    const prefix = `${expectedParent}/${collectionId}/`;
    expect(res.name!.startsWith(prefix)).toBeTrue();
    const id = res.name!.slice(prefix.length);
    expect(id).toMatch(/^[A-Za-z0-9]{20}$/);
    expect(res.createTime).toBeDefined();
    expect(res.updateTime).toBeDefined();
    expect(timestampToNs(res.createTime)).toBe(timestampToNs(res.updateTime));
    return id;
}

describe.each(editions)('$description - CreateDocument server-assigned auto-ID', fs => {
    const autoIdCollection = `autoIdItems_${fs.collection.parent?.id ?? 'top'}`;

    test('assigns unique 20-char [A-Za-z0-9] IDs for omitted/empty documentId across top-level, subcollection, empty/omitted document, and mask', async () => {
        const subParentRef = fs.collection.doc();
        const topParent = `${databasePath(fs.firestore)}/documents`;
        const subParent = documentPath(fs.firestore, subParentRef);
        const createdRefs: DocumentReference[] = [];

        try {
            // 1. Top-level collection with omitted documentId + populated fields.
            const topOmitted = await callRawUnaryRpc<Record<string, unknown>, RawCreateDocumentResponse>(fs.firestore, 'createDocument', {
                parent: topParent,
                collectionId: autoIdCollection,
                document: { fields: rawFieldsWithTtl({ kind: { stringValue: 'top-omitted' } }) },
            });
            const topId1 = assertAutoIdDoc(topOmitted, topParent, autoIdCollection);
            const topRef1 = fs.firestore.collection(autoIdCollection).doc(topId1);
            createdRefs.push(topRef1);
            expect(readData((await topRef1.get()).data())).toEqual({ kind: 'top-omitted' });

            // 2. Top-level collection with explicit empty documentId: '' + empty fields {}.
            const topEmptyFields = await callRawUnaryRpc<Record<string, unknown>, RawCreateDocumentResponse>(
                fs.firestore,
                'createDocument',
                {
                    parent: topParent,
                    collectionId: autoIdCollection,
                    documentId: '',
                    document: { fields: {} },
                },
            );
            const topId2 = assertAutoIdDoc(topEmptyFields, topParent, autoIdCollection);
            expect(topId2).not.toBe(topId1);
            expect(topEmptyFields.fields ?? {}).toEqual({});
            const topRef2 = fs.firestore.collection(autoIdCollection).doc(topId2);
            createdRefs.push(topRef2);
            const snap2 = await topRef2.get();
            expect(snap2.exists).toBeTrue();
            expect(snap2.data()).toEqual({});

            // 3. Top-level collection with omitted document (undefined) and omitted documentId.
            const topOmittedDoc = await callRawUnaryRpc<Record<string, unknown>, RawCreateDocumentResponse>(
                fs.firestore,
                'createDocument',
                {
                    parent: topParent,
                    collectionId: autoIdCollection,
                },
            );
            const topId3 = assertAutoIdDoc(topOmittedDoc, topParent, autoIdCollection);
            expect(topId3).not.toBe(topId1);
            expect(topId3).not.toBe(topId2);
            expect(topOmittedDoc.fields ?? {}).toEqual({});
            const topRef3 = fs.firestore.collection(autoIdCollection).doc(topId3);
            createdRefs.push(topRef3);
            expect((await topRef3.get()).exists).toBeTrue();

            // 4. Nested subcollection under a phantom parent with mask filtering returned fields only.
            const subMasked = await callRawUnaryRpc<Record<string, unknown>, RawCreateDocumentResponse>(fs.firestore, 'createDocument', {
                parent: subParent,
                collectionId: 'sub',
                documentId: '',
                document: {
                    fields: rawFieldsWithTtl({
                        keep: { stringValue: 'visible' },
                        secret: { integerValue: '42' },
                    }),
                },
                mask: { fieldPaths: ['keep'] },
            });
            const subId = assertAutoIdDoc(subMasked, subParent, 'sub');
            expect(Object.keys(subMasked.fields ?? {})).toEqual(['keep']);
            expect(subMasked.fields?.keep).toMatchObject({ stringValue: 'visible' });
            const subDocRef = subParentRef.collection('sub').doc(subId);
            createdRefs.push(subDocRef);
            expect(readData((await subDocRef.get()).data())).toEqual({ keep: 'visible', secret: 42 });
        } finally {
            await Promise.all(createdRefs.map(ref => ref.delete().catch(() => undefined)));
        }
    });

    test('rejects invalid explicit documentId and non-empty document.name with 3 INVALID_ARGUMENT', async () => {
        const parent = collectionParentPath(fs.firestore, fs.collection);
        const collectionId = fs.collection.id;

        for (const badId of ['.', '..', '__reserved__', 'a/b', 'x'.repeat(1501)]) {
            await expectGrpcCode(
                callRawUnaryRpc(fs.firestore, 'createDocument', {
                    parent,
                    collectionId,
                    documentId: badId,
                    document: { fields: rawFieldsWithTtl({ x: { integerValue: '1' } }) },
                }),
                3,
            );
        }

        await expectGrpcCode(
            callRawUnaryRpc(fs.firestore, 'createDocument', {
                parent,
                collectionId,
                document: {
                    name: `${parent}/${collectionId}/explicit`,
                    fields: rawFieldsWithTtl({ x: { integerValue: '1' } }),
                },
            }),
            3,
        );
    });
});

describe.each(editions)('$description - precondition edge cases', fs => {
    let docRef: DocumentReference;
    beforeEach(async () => {
        docRef = fs.collection.doc();
    });

    test('updating a non-existing document rejects with 5 NOT_FOUND', async () => {
        await expect(docRef.update({ foo: 'bar' })).rejects.toThrow('5 NOT_FOUND');
    });

    test('deleting a non-existing document with exists=true rejects with 5 NOT_FOUND', async () => {
        await expect(docRef.delete({ exists: true })).rejects.toThrow('5 NOT_FOUND');
    });

    test('updating or deleting an existing document with mismatched lastUpdateTime rejects with 9 FAILED_PRECONDITION', async () => {
        await docRef.set(writeData({ foo: 'initial' }));
        const wrongTime = Timestamp.fromMillis(1_000_000);

        await expect(docRef.update({ foo: 'updated' }, { lastUpdateTime: wrongTime })).rejects.toThrow('9 FAILED_PRECONDITION');
        await expect(docRef.delete({ lastUpdateTime: wrongTime })).rejects.toThrow('9 FAILED_PRECONDITION');
    });

    test('updating or deleting a non-existing document with lastUpdateTime rejects with 9 FAILED_PRECONDITION', async () => {
        const wrongTime = Timestamp.fromMillis(1_000_000);

        await expect(docRef.update({ foo: 'updated' }, { lastUpdateTime: wrongTime })).rejects.toThrow('9 FAILED_PRECONDITION');
        await expect(docRef.delete({ lastUpdateTime: wrongTime })).rejects.toThrow('9 FAILED_PRECONDITION');
    });

    test('updating or deleting a deleted document with its delete writeTime rejects with 9 FAILED_PRECONDITION', async () => {
        await docRef.set(writeData({ foo: 'initial' }));
        const { writeTime: deleteTime } = await docRef.delete();

        if (connection === 'JAVA EMULATOR') {
            // Java emulator non-conformance: returns 5 NOT_FOUND on update and succeeds on delete when
            // given lastUpdateTime === deleteTime, instead of rejecting both with 9 FAILED_PRECONDITION
            // like Cloud Firestore and the Rust emulator.
            await expect(docRef.update({ foo: 'after-delete' }, { lastUpdateTime: deleteTime })).rejects.toThrow('5 NOT_FOUND');
            await expect(docRef.delete({ lastUpdateTime: deleteTime })).resolves.toBeDefined();
        } else {
            await expect(docRef.update({ foo: 'after-delete' }, { lastUpdateTime: deleteTime })).rejects.toThrow('9 FAILED_PRECONDITION');
            await expect(docRef.delete({ lastUpdateTime: deleteTime })).rejects.toThrow('9 FAILED_PRECONDITION');
        }
    });

    test('failed multi-write batch leaves earlier document untouched', async () => {
        const missingRef = fs.collection.doc();
        const batch = fs.firestore.batch();
        batch.set(docRef, writeData({ committed: true }));
        batch.update(missingRef, { missing: true });

        await expect(batch.commit()).rejects.toThrow('5 NOT_FOUND');
        expect(await docRef.get()).toHaveProperty('exists', false);
    });

    test('raw Commit WriteResult.updateTime is null on deletes while commitTime advances monotonically', async () => {
        const db = databasePath(fs.firestore);
        const path = documentPath(fs.firestore, docRef);

        // Consecutive deletes of a never-existing document: updateTime is unset, commitTime advances.
        const delMissing1 = await callRawUnaryRpc<Record<string, unknown>, RawCommitResponse>(fs.firestore, 'commit', {
            database: db,
            writes: [{ delete: path }],
        });
        expect(delMissing1.writeResults).toHaveLength(1);
        expect(delMissing1.writeResults?.[0]?.updateTime ?? null).toBeNull();
        const t1 = timestampToNs(delMissing1.commitTime);

        const delMissing2 = await callRawUnaryRpc<Record<string, unknown>, RawCommitResponse>(fs.firestore, 'commit', {
            database: db,
            writes: [{ delete: path }],
        });
        expect(delMissing2.writeResults).toHaveLength(1);
        expect(delMissing2.writeResults?.[0]?.updateTime ?? null).toBeNull();
        const t2 = timestampToNs(delMissing2.commitTime);
        expect(t2).toBeGreaterThan(t1);

        // Create and delete an existing document: updateTime is still unset on delete.
        await docRef.set(writeData({ foo: 'live' }));
        const delExisting = await callRawUnaryRpc<Record<string, unknown>, RawCommitResponse>(fs.firestore, 'commit', {
            database: db,
            writes: [{ delete: path }],
        });
        expect(delExisting.writeResults).toHaveLength(1);
        expect(delExisting.writeResults?.[0]?.updateTime ?? null).toBeNull();
        const t3 = timestampToNs(delExisting.commitTime);
        expect(t3).toBeGreaterThan(t2);

        // Deleting the already-deleted document again: updateTime remains unset and commitTime advances.
        const delAlreadyDeleted = await callRawUnaryRpc<Record<string, unknown>, RawCommitResponse>(fs.firestore, 'commit', {
            database: db,
            writes: [{ delete: path }],
        });
        expect(delAlreadyDeleted.writeResults).toHaveLength(1);
        expect(delAlreadyDeleted.writeResults?.[0]?.updateTime ?? null).toBeNull();
        const t4 = timestampToNs(delAlreadyDeleted.commitTime);
        expect(t4).toBeGreaterThan(t3);
    });

    test('multi-write Commit WriteResult.updateTime matches post-commit state for [delete, update] and [update, delete]', async () => {
        const db = databasePath(fs.firestore);
        const path = documentPath(fs.firestore, docRef);
        const fields = rawFieldsWithTtl({ k: { stringValue: 'same' } });

        // 1. `[delete, update(same fields)]` on an existing doc recreates it: createTime advances
        //    and BOTH WriteResults report the post-commit updateTime (`commitTime`).
        await callRawUnaryRpc<Record<string, unknown>, RawCommitResponse>(fs.firestore, 'commit', {
            database: db,
            writes: [{ update: { name: path, fields } }],
        });
        const before = await docRef.get();
        expect(before.exists).toBeTrue();
        expect(before.createTime).toBeDefined();

        const recreate = await callRawUnaryRpc<Record<string, unknown>, RawCommitResponse>(fs.firestore, 'commit', {
            database: db,
            writes: [{ delete: path }, { update: { name: path, fields } }],
        });
        expect(recreate.writeResults).toHaveLength(2);
        const recreateCommitNs = timestampToNs(recreate.commitTime);
        expect(timestampToNs(recreate.writeResults?.[0]?.updateTime ?? undefined)).toBe(recreateCommitNs);
        expect(timestampToNs(recreate.writeResults?.[1]?.updateTime ?? undefined)).toBe(recreateCommitNs);

        const after = await docRef.get();
        expect(after.exists).toBeTrue();
        expect(after.createTime!.toMillis()).toBeGreaterThanOrEqual(before.createTime!.toMillis());
        expect(after.createTime!.isEqual(before.createTime!)).toBeFalse();
        expect(readData(after.data())).toEqual({ k: 'same' });

        // 2. `[update(+serverTimestamp), delete(exists: true)]` on a never-existing doc evaluates
        //    transforms and intra-batch preconditions, leaves the doc absent, and sets
        //    `updateTime: null` on BOTH WriteResults.
        const ephemeralRef = fs.collection.doc();
        const ephemeralPath = documentPath(fs.firestore, ephemeralRef);
        const ephemeral = await callRawUnaryRpc<Record<string, unknown>, RawCommitResponse>(fs.firestore, 'commit', {
            database: db,
            writes: [
                {
                    update: { name: ephemeralPath, fields },
                    updateTransforms: [{ fieldPath: 'ts', setToServerValue: 'REQUEST_TIME' }],
                },
                {
                    delete: ephemeralPath,
                    currentDocument: { exists: true },
                },
            ],
        });
        expect(ephemeral.writeResults).toHaveLength(2);
        expect(ephemeral.writeResults?.[0]?.updateTime ?? null).toBeNull();
        expect(ephemeral.writeResults?.[0]?.transformResults).toHaveLength(1);
        expect(ephemeral.writeResults?.[0]?.transformResults?.[0]).toHaveProperty('timestampValue');
        expect(ephemeral.writeResults?.[1]?.updateTime ?? null).toBeNull();
        expect(await ephemeralRef.get()).toHaveProperty('exists', false);
    });
});

describe.each(editions)('$description - transaction commit and rollback lifecycle', fs => {
    let docRef: DocumentReference;
    beforeEach(async () => {
        docRef = fs.collection.doc();
        await docRef.set(writeData({ v: 1 }));
    });

    test('rollback is idempotent after explicit rollback and after failed commits (ALREADY_EXISTS, NOT_FOUND, FAILED_PRECONDITION)', async () => {
        const db = databasePath(fs.firestore);
        const existingPath = documentPath(fs.firestore, docRef);
        const missingPath = documentPath(fs.firestore, fs.collection.doc());

        // Double rollback on an active read-write transaction.
        const txRb = await beginTxn(fs.firestore, { readWrite: {} });
        await callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: txRb });
        await callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: txRb });

        // Java emulator non-conformance: returns 10 ABORTED when reading a transaction closed by a
        // failed commit instead of Cloud Firestore and the Rust emulator's 3 INVALID_ARGUMENT.
        const closedTxnReadCode = connection === 'JAVA EMULATOR' ? 10 : 3;

        // Failed commit with 6 ALREADY_EXISTS closes the transaction and accepts idempotent Rollback.
        const txExists = await beginTxn(fs.firestore, { readWrite: {} });
        await expectGrpcCode(
            callRawUnaryRpc(fs.firestore, 'commit', {
                database: db,
                transaction: txExists,
                writes: [
                    {
                        update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '2' } }) },
                        currentDocument: { exists: false },
                    },
                ],
            }),
            6,
        );
        await expectGrpcCode(
            callRawUnaryRpc(fs.firestore, 'getDocument', { name: existingPath, transaction: txExists }),
            closedTxnReadCode,
        );
        await callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: txExists });
        await callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: txExists });

        // Failed commit with 5 NOT_FOUND accepts idempotent Rollback.
        const txNotFound = await beginTxn(fs.firestore, { readWrite: {} });
        await expectGrpcCode(
            callRawUnaryRpc(fs.firestore, 'commit', {
                database: db,
                transaction: txNotFound,
                writes: [
                    {
                        update: { name: missingPath, fields: rawFieldsWithTtl({ v: { integerValue: '1' } }) },
                        currentDocument: { exists: true },
                    },
                ],
            }),
            5,
        );
        await callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: txNotFound });

        // Failed commit with 9 FAILED_PRECONDITION closes the transaction and accepts idempotent Rollback.
        const txPrecond = await beginTxn(fs.firestore, { readWrite: {} });
        await expectGrpcCode(
            callRawUnaryRpc(fs.firestore, 'commit', {
                database: db,
                transaction: txPrecond,
                writes: [
                    {
                        update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '3' } }) },
                        currentDocument: { updateTime: { seconds: 1_000, nanos: 0 } },
                    },
                ],
            }),
            9,
        );
        await expectGrpcCode(
            callRawUnaryRpc(fs.firestore, 'getDocument', { name: existingPath, transaction: txPrecond }),
            closedTxnReadCode,
        );
        await callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: txPrecond });
    });

    test('rollback rejects with 10 ABORTED after a succeeded commit and rejects malformed tokens with 3 INVALID_ARGUMENT', async () => {
        const db = databasePath(fs.firestore);
        const existingPath = documentPath(fs.firestore, docRef);

        // Succeeded RW commit with writes -> Rollback returns 10 ABORTED (even on repeat).
        const txRwWrite = await beginTxn(fs.firestore, { readWrite: {} });
        await callRawUnaryRpc(fs.firestore, 'commit', {
            database: db,
            transaction: txRwWrite,
            writes: [{ update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '2' } }) } }],
        });
        await expectRollbackAfterCommit(callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: txRwWrite }));
        await expectRollbackAfterCommit(callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: txRwWrite }));

        // Succeeded RW commit with empty writes -> Rollback returns 10 ABORTED.
        const txRwEmpty = await beginTxn(fs.firestore, { readWrite: {} });
        await callRawUnaryRpc(fs.firestore, 'commit', { database: db, transaction: txRwEmpty, writes: [] });
        await expectRollbackAfterCommit(callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: txRwEmpty }));

        // Succeeded RO commit with empty writes -> Rollback returns 10 ABORTED.
        const txRoEmpty = await beginTxn(fs.firestore, { readOnly: {} });
        await callRawUnaryRpc(fs.firestore, 'commit', { database: db, transaction: txRoEmpty, writes: [] });
        await expectRollbackAfterCommit(callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: txRoEmpty }));

        // Empty and malformed tokens -> 3 INVALID_ARGUMENT.
        await expectGrpcCode(callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: Buffer.alloc(0) }), 3);
        await expectGrpcCode(callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: Buffer.from('not-a-valid-token') }), 3);
    });

    test('commit request validation error preserves active read-write and read-only transactions', async () => {
        const db = databasePath(fs.firestore);
        const existingPath = documentPath(fs.firestore, docRef);
        const invalidWrites: Array<Record<string, unknown>> = [
            { update: { name: existingPath, fields: rawFieldsWithTtl({ __bad__: { integerValue: '1' } }) } },
            {
                update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '9' } }) },
                updateTransforms: [{ fieldPath: 'ts', setToServerValue: 'SERVER_VALUE_UNSPECIFIED' }],
            },
            {
                update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '9' } }) },
                currentDocument: { updateTime: { seconds: -1, nanos: 0 } },
            },
            {
                update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '9' } }) },
                currentDocument: { updateTime: { seconds: 10, nanos: -1 } },
            },
        ];

        // RW transaction stays active after request validation errors and can still commit.
        const txRw = await beginTxn(fs.firestore, { readWrite: {} });
        for (const badWrite of invalidWrites) {
            await expectGrpcCode(
                callRawUnaryRpc(fs.firestore, 'commit', {
                    database: db,
                    transaction: txRw,
                    writes: [badWrite],
                }),
                3,
            );
            await callRawUnaryRpc(fs.firestore, 'getDocument', { name: existingPath, transaction: txRw });
        }
        await callRawUnaryRpc(fs.firestore, 'commit', {
            database: db,
            transaction: txRw,
            writes: [{ update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '4' } }) } }],
        });
        expect(readData((await docRef.get()).data())).toEqual({ v: 4 });

        // RO transaction also stays active after request validation errors.
        const txRo = await beginTxn(fs.firestore, { readOnly: {} });
        for (const badWrite of invalidWrites) {
            await expectGrpcCode(
                callRawUnaryRpc(fs.firestore, 'commit', {
                    database: db,
                    transaction: txRo,
                    writes: [badWrite],
                }),
                3,
            );
            await callRawUnaryRpc(fs.firestore, 'getDocument', { name: existingPath, transaction: txRo });
        }
        await callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: txRo });
    });

    test('commit with valid write on read-only transaction closes it, allows idempotent rollback, and rejects retry', async () => {
        const db = databasePath(fs.firestore);
        const existingPath = documentPath(fs.firestore, docRef);

        const txRo = await beginTxn(fs.firestore, { readOnly: {} });
        await expectGrpcCode(
            callRawUnaryRpc(fs.firestore, 'beginTransaction', {
                database: db,
                options: { readWrite: { retryTransaction: txRo } },
            }),
            3,
        );
        await expectGrpcCode(
            callRawUnaryRpc(fs.firestore, 'commit', {
                database: db,
                transaction: txRo,
                writes: [{ update: { name: existingPath, fields: rawFieldsWithTtl({ v: { integerValue: '5' } }) } }],
            }),
            3,
        );
        if (connection === 'JAVA EMULATOR') {
            // Java emulator non-conformance: leaves the read-only transaction open after rejecting a
            // write commit instead of closing it and returning 3 INVALID_ARGUMENT like Cloud Firestore
            // and the Rust emulator.
            await callRawUnaryRpc(fs.firestore, 'getDocument', { name: existingPath, transaction: txRo });
        } else {
            await expectGrpcCode(callRawUnaryRpc(fs.firestore, 'getDocument', { name: existingPath, transaction: txRo }), 3);
        }
        await callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: txRo });
        await callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: txRo });
        await expectGrpcCode(
            callRawUnaryRpc(fs.firestore, 'beginTransaction', {
                database: db,
                options: { readWrite: { retryTransaction: txRo } },
            }),
            3,
        );
    });

    test('SDK runTransaction failing commit with ALREADY_EXISTS releases locks and allows subsequent writes', async () => {
        await expect(
            fs.firestore.runTransaction(async txn => {
                const snap = await txn.get(docRef);
                expect(snap.exists).toBeTrue();
                txn.create(docRef, writeData({ v: 99 }));
            }),
        ).rejects.toThrow('6 ALREADY_EXISTS');

        await docRef.update({ v: 2 });
        expect(readData((await docRef.get()).data())).toEqual({ v: 2 });
    });
});

const optimisticEditions = editions.filter(e => e.concurrencyMode === 'optimistic');
if (optimisticEditions.length > 0) {
    describe.each(optimisticEditions)('$description - optimistic aborted commit rollback', fs => {
        test('optimistic ABORTED commit closes the transaction and allows idempotent rollback', async () => {
            const docRef = fs.collection.doc();
            await docRef.set(writeData({ v: 1 }));
            const db = databasePath(fs.firestore);
            const path = documentPath(fs.firestore, docRef);

            const tx = await beginTxn(fs.firestore, { readWrite: {} });
            await callRawUnaryRpc(fs.firestore, 'getDocument', { name: path, transaction: tx });
            await docRef.set(writeData({ v: 2 }));

            await expectGrpcCode(
                callRawUnaryRpc(fs.firestore, 'commit', {
                    database: db,
                    transaction: tx,
                    writes: [{ update: { name: path, fields: rawFieldsWithTtl({ v: { integerValue: '3' } }) } }],
                }),
                10,
            );
            await expectGrpcCode(callRawUnaryRpc(fs.firestore, 'getDocument', { name: path, transaction: tx }), 3);
            await callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: tx });
            await callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: tx });
        });
    });
}

describe.each(editions.filter(e => e.concurrencyMode === 'pessimistic'))('$description - concurrent rollback during blocked commit', fs => {
    test('rollback while commit is blocked waiting on locks succeeds without aborting the commit', async () => {
        const docRef = fs.collection.doc();
        await docRef.set(writeData({ v: 1 }));
        const db = databasePath(fs.firestore);
        const path = documentPath(fs.firestore, docRef);

        const blocker = await beginTxn(fs.firestore, { readWrite: {} });
        await callRawUnaryRpc(fs.firestore, 'getDocument', { name: path, transaction: blocker });

        const committer = await beginTxn(fs.firestore, { readWrite: {} });
        let commitSettled = false;
        const commitPromise = callRawUnaryRpc(fs.firestore, 'commit', {
            database: db,
            transaction: committer,
            writes: [{ update: { name: path, fields: rawFieldsWithTtl({ v: { integerValue: '42' } }) } }],
        }).finally(() => {
            commitSettled = true;
        });

        let blockerReleased = false;
        try {
            await time(250);
            expect(commitSettled).toBeFalse();

            // Rollback while Commit is blocked waiting on locks returns OK immediately without aborting Commit.
            await callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: committer });
            await time(150);
            if (connection === 'JAVA EMULATOR') {
                // Java emulator non-conformance: rolling back a commit blocked on locks aborts the
                // commit with 10 ABORTED instead of letting it succeed like Cloud Firestore and the
                // Rust emulator.
                expect(commitSettled).toBeTrue();
                await expectGrpcCode(commitPromise, 10);
                blockerReleased = true;
                await callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: blocker });
                expect(readData((await docRef.get()).data())).toEqual({ v: 1 });
            } else {
                expect(commitSettled).toBeFalse();

                blockerReleased = true;
                await callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: blocker });
                await commitPromise;

                expect(readData((await docRef.get()).data())).toEqual({ v: 42 });
                await expectGrpcCode(callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: committer }), 10);
            }
        } finally {
            if (!blockerReleased) {
                await callRawUnaryRpc(fs.firestore, 'rollback', { database: db, transaction: blocker }).catch(() => {});
            }
            await commitPromise.catch(() => {});
        }
    });
});
