import {
    CollectionReference,
    DocumentData,
    DocumentReference,
    FieldPath,
    FieldValue,
    Firestore,
    Query,
    QuerySnapshot,
    Timestamp,
    VectorQuery,
} from '@google-cloud/firestore';
import { fromEventPattern } from '@skunkteam/sherlock-utils';
import assert from 'assert';
import type { EventEmitter } from 'events';
import { omit, range } from 'lodash';
import { setTimeout as time } from 'timers/promises';
import { RawDocument, connection, editions, notImplementedInJava, readData, toRunQueryProto, writeData } from './utils';

describe.each(editions)('$description', fs => {
    describe('listen to query updates', () => {
        describe.each([
            {
                description: 'full collection',
                createDoc: async (coll: CollectionReference, data: DocumentData) => {
                    const included = coll.doc();
                    // SubCollection with the same name as the main collection
                    const notIncluded = subCollection(coll).doc();
                    await included.create(writeData({ included: true, ...data }));
                    await notIncluded.create(writeData({ included: false, ...data }));

                    return [included, notIncluded];
                },
                query: (coll: Query) => coll,
                removeDoc: (doc: DocumentReference) => doc.delete(),
            },
            {
                description: 'equality query',
                createDoc: async (coll: CollectionReference, data: DocumentData) => {
                    const included = coll.doc();
                    const notIncluded = coll.doc();
                    await included.create(writeData({ included: true, ...data }));
                    await notIncluded.create(writeData({ included: false, ...data }));
                    return [included, notIncluded];
                },
                query: (coll: Query) => coll.where('included', '==', true).orderBy('included'),
                removeDoc: (doc: DocumentReference) => doc.update({ included: false }),
            },
            {
                description: 'inequality query',
                createDoc: async (coll: CollectionReference, data: DocumentData) => {
                    const included = coll.doc();
                    const notIncluded = coll.doc();
                    await included.create(writeData({ included: true, ...data }));
                    await notIncluded.create(writeData({ included: false, ...data }));
                    return [included, notIncluded];
                },
                query: (coll: Query) => coll.where('included', '!=', false).orderBy('included'),
                removeDoc: (doc: DocumentReference) => doc.update({ included: false }),
            },
            {
                description: 'greater than query',
                createDoc: async (coll: CollectionReference, data: DocumentData) => {
                    const included = coll.doc();
                    const notIncluded = coll.doc();
                    await included.create(writeData({ included: true, number: 1_000, ...data }));
                    await notIncluded.create(writeData({ included: false, number: -1_000, ...data }));
                    return [included, notIncluded];
                },
                query: (coll: Query) => coll.where('number', '>=', 0).orderBy('number'),
                removeDoc: (doc: DocumentReference) => doc.update({ number: -0.1 }),
            },
        ] as const)('$description', ({ createDoc, query, removeDoc }) => {
            describe('single (relevant) document', () => {
                test.concurrent('create, listen, stop', async () => {
                    const coll = subCollection();

                    await createDoc(coll, { some: 'data' });
                    const { stop, getCurrent } = listen(query(coll));

                    expect(await getCurrent()).toEqual([{ some: 'data' }]);

                    stop();
                });

                test.concurrent('create, listen, update, stop', async () => {
                    const coll = subCollection();

                    const docs = await createDoc(coll, { some: 'data' });
                    const { stop, getCurrent, getNext } = listen(query(coll));

                    expect(await getCurrent()).toEqual([{ some: 'data' }]);

                    const [secondData] = await Promise.all([getNext(), update(docs, { some: 'other data' })]);

                    expect(secondData).toEqual([{ some: 'other data' }]);

                    stop();
                });

                test.concurrent('listen, create, update, stop', async () => {
                    const coll = subCollection();

                    const { stop, getCurrent, getNext } = listen(query(coll));
                    expect(await getCurrent()).toEqual([]);

                    const resultPromise = getNext();
                    const docs = await createDoc(coll, { some: 'data' });
                    expect(await resultPromise).toEqual([{ some: 'data' }]);

                    const [secondData] = await Promise.all([getNext(), update(docs, { some: 'other data' })]);

                    expect(secondData).toEqual([{ some: 'other data' }]);

                    stop();
                });
            });

            test.concurrent('add/remove relevant documents', async () => {
                const coll = subCollection();
                const otherColl = subCollection();

                const { stop, getCurrent, getNext, queryResults } = listen(query(coll));
                expect(await getCurrent()).toEqual([]);

                const docPairs: DocumentReference[][] = [];
                for (let i = 1; i < 10; i++) {
                    const data = { some: 'doc: ' + i };
                    const [newData, docs] = await Promise.all([getNext(), createDoc(coll, data)]);
                    docPairs.push(docs);
                    expect(newData).toBeArrayOfSize(i);
                    // Also add same data in unrelated collection, which should not be included in query.
                    await createDoc(otherColl, data);
                }

                while (docPairs.length) {
                    const docsToRemove = docPairs.pop();
                    assert(docsToRemove);
                    const [newData] = await Promise.all([getNext(), ...docsToRemove.map(removeDoc)]);
                    expect(newData).toBeArrayOfSize(docPairs.length);
                }

                stop();

                expect(queryResults).toHaveLength(19);
            });

            test.concurrent('batch write', async () => {
                const coll = subCollection();

                const refs = await Promise.all(range(5).map(i => createDoc(coll, { some: 'doc: ' + i }))).then(r => r.flat());

                const { stop, getCurrent, getNext, queryResults } = listen(query(coll));
                expect(await getCurrent()).toBeArrayOfSize(5);

                const updateBatch = fs.firestore.batch();
                for (const ref of refs) {
                    updateBatch.update(ref, { with: 'update' });
                }
                const [newData] = await Promise.all([getNext(), updateBatch.commit()]);
                expect(newData).toBeArrayOfSize(5);
                for (const data of newData) {
                    expect(data).toEqual({ some: expect.stringMatching(/^doc: \d$/), with: 'update' });
                }

                const deleteBatch = fs.firestore.batch();
                for (const ref of refs) {
                    deleteBatch.delete(ref);
                }
                const [noData] = await Promise.all([getNext(), deleteBatch.commit()]);
                expect(noData).toBeArrayOfSize(0);

                // There should only be 3 updates:
                // 1. the initial update for the listen
                // 2. the update batch
                // 3. the delete batch
                expect(queryResults).toBeArrayOfSize(3);

                stop();
            });

            test.concurrent('limit', async () => {
                const coll = subCollection();

                const { stop, getCurrent, getNext } = listen(query(coll).orderBy('ordered').limit(3));
                expect(await getCurrent()).toEqual([]);

                const [onlyOne, [refOne]] = await Promise.all([getNext(), createDoc(coll, { ordered: 1 })]);
                expect(onlyOne).toEqual([{ ordered: 1 }]);

                const [nowTwo] = await Promise.all([getNext(), createDoc(coll, { ordered: 5 })]);
                expect(nowTwo).toEqual([{ ordered: 1 }, { ordered: 5 }]);

                const [nowThree, [refThree]] = await Promise.all([getNext(), createDoc(coll, { ordered: 3 })]);
                expect(nowThree).toEqual([{ ordered: 1 }, { ordered: 3 }, { ordered: 5 }]);

                const [replacedOne] = await Promise.all([getNext(), createDoc(coll, { ordered: 4 })]);
                expect(replacedOne).toEqual([{ ordered: 1 }, { ordered: 3 }, { ordered: 4 }]);

                const [movedOne] = await Promise.all([getNext(), refThree.update({ ordered: 10 })]);
                expect(movedOne).toEqual([{ ordered: 1 }, { ordered: 4 }, { ordered: 5 }]);

                const [removed] = await Promise.all([getNext(), removeDoc(refOne)]);
                expect(removed).toEqual([{ ordered: 4 }, { ordered: 5 }, { ordered: 10 }]);

                stop();
            });
        });
    });

    describe('array-contains-any and not-in live queries', () => {
        test.concurrent(
            'array-contains-any with limit(3) tracks additions, in-place updates, removals, batches, and deletions',
            async () => {
                const coll = subCollection();
                const q = coll.where('tags', 'array-contains-any', ['alpha', 'beta']).orderBy(FieldPath.documentId()).limit(3);
                const { stop, getCurrent, getNext } = listen(q, {
                    transform: snap => snap.docs.map(d => ({ id: d.id, ...readData(d.data()) })),
                });
                try {
                    expect(await getCurrent()).toEqual([]);

                    const [snap1] = await Promise.all([getNext(), coll.doc('d2').create(writeData({ tags: ['alpha'], note: 'v1' }))]);
                    expect(snap1).toEqual([{ id: 'd2', tags: ['alpha'], note: 'v1' }]);

                    // Non-matching doc does not alter snapshot; add d5 and d1 next.
                    await coll.doc('d0').create(writeData({ tags: ['gamma'] }));

                    const [snap2] = await Promise.all([getNext(), coll.doc('d5').create(writeData({ tags: ['beta'] }))]);
                    expect(snap2.map(d => d.id)).toEqual(['d2', 'd5']);

                    const [snap3] = await Promise.all([getNext(), coll.doc('d1').create(writeData({ tags: ['alpha', 'gamma'] }))]);
                    expect(snap3.map(d => d.id)).toEqual(['d1', 'd2', 'd5']);

                    // Adding d3 pushes d5 beyond limit(3).
                    const [snap4] = await Promise.all([getNext(), coll.doc('d3').create(writeData({ tags: ['beta'] }))]);
                    expect(snap4.map(d => d.id)).toEqual(['d1', 'd2', 'd3']);

                    // In-place update on matching d2 preserves membership while delivering updated field.
                    const [snap5] = await Promise.all([getNext(), coll.doc('d2').update({ note: 'v2' })]);
                    expect(snap5).toEqual([
                        { id: 'd1', tags: ['alpha', 'gamma'] },
                        { id: 'd2', tags: ['alpha'], note: 'v2' },
                        { id: 'd3', tags: ['beta'] },
                    ]);

                    // Removing 'alpha' from d2 lets d5 re-enter the limit(3) window.
                    const [snap6] = await Promise.all([getNext(), coll.doc('d2').update({ tags: ['gamma'] })]);
                    expect(snap6.map(d => d.id)).toEqual(['d1', 'd3', 'd5']);

                    // Batch write adds d4 and deletes d5.
                    const batch = fs.firestore.batch();
                    batch.set(coll.doc('d4'), writeData({ tags: ['alpha'] }));
                    batch.delete(coll.doc('d5'));
                    const [snap7] = await Promise.all([getNext(), batch.commit()]);
                    expect(snap7.map(d => d.id)).toEqual(['d1', 'd3', 'd4']);

                    // Direct deletion of d1 leaves d3 and d4.
                    const [snap8] = await Promise.all([getNext(), coll.doc('d1').delete()]);
                    expect(snap8.map(d => d.id)).toEqual(['d3', 'd4']);
                } finally {
                    stop();
                }
            },
        );

        test.concurrent('not-in with orderBy and limit(3) tracks additions, updates, batches, and deletions', async () => {
            const coll = subCollection();
            const q = coll.where('status', 'not-in', ['archived', 'deleted']).orderBy('status').limit(3);
            const { stop, getCurrent, getNext } = listen<{ id: string; status: string; v: number }>(q, {
                transform: snap => snap.docs.map(d => ({ id: d.id, ...readData<{ status: string; v: number }>(d.data()) })),
            });
            try {
                expect(await getCurrent()).toEqual([]);

                // Excluded docs (`archived` and missing `status`) do not enter snapshot.
                await Promise.all([
                    coll.doc('skip-arch').create(writeData({ status: 'archived' })),
                    coll.doc('skip-missing').create(writeData({ other: true })),
                ]);

                const [snap1] = await Promise.all([getNext(), coll.doc('s-d').create(writeData({ status: 'd', v: 1 }))]);
                expect(snap1).toEqual([{ id: 's-d', status: 'd', v: 1 }]);

                const [snap2] = await Promise.all([getNext(), coll.doc('s-b').create(writeData({ status: 'b', v: 1 }))]);
                expect(snap2.map(d => d.id)).toEqual(['s-b', 's-d']);

                const [snap3] = await Promise.all([getNext(), coll.doc('s-a').create(writeData({ status: 'a', v: 1 }))]);
                expect(snap3.map(d => d.id)).toEqual(['s-a', 's-b', 's-d']);

                // Adding status 'c' pushes 's-d' out of limit(3).
                const [snap4] = await Promise.all([getNext(), coll.doc('s-c').create(writeData({ status: 'c', v: 1 }))]);
                expect(snap4.map(d => d.id)).toEqual(['s-a', 's-b', 's-c']);

                // In-place update on matching s-b updates field value cleanly.
                const [snap5] = await Promise.all([getNext(), coll.doc('s-b').update({ v: 2 })]);
                expect(snap5.find(d => d.id === 's-b')?.v).toBe(2);

                // Updating s-b to 'deleted' removes it and admits s-d back into window.
                const [snap6] = await Promise.all([getNext(), coll.doc('s-b').update({ status: 'deleted' })]);
                expect(snap6.map(d => d.id)).toEqual(['s-a', 's-c', 's-d']);

                // Batch adds 'e' and deletes s-a.
                const batch = fs.firestore.batch();
                batch.set(coll.doc('s-e'), writeData({ status: 'e', v: 1 }));
                batch.delete(coll.doc('s-a'));
                const [snap7] = await Promise.all([getNext(), batch.commit()]);
                expect(snap7.map(d => d.id)).toEqual(['s-c', 's-d', 's-e']);
            } finally {
                stop();
            }
        });
    });

    describe('raw listen QueryTarget resume_type', () => {
        function expectExistenceFilterCount(actual: number | undefined, expected: number, requiredOnRust = true): void {
            // Live Cloud (both Standard and Enterprise) nondeterministically omits ExistenceFilter
            // on unchanged-count and deletion resumes; Rust emits it on Standard, and on
            // Enterprise when deletions occur or zero changes are emitted.
            if (connection === 'RUST EMULATOR' && requiredOnRust) {
                expect(actual).toBe(expected);
            } else if (actual !== undefined) {
                expect(actual).toBe(expected);
            }
        }

        test.concurrent(
            'rejects invalid readTime and malformed resumeToken via TargetChange(REMOVE) and falls back on empty resumeToken',
            async () => {
                const coll = subCollection();
                await coll.doc('d1').set(writeData({ v: 1 }));
                const proto = toRunQueryProto(coll);
                const database = proto.parent.split('/documents')[0];
                const futureSeconds = Math.floor(Date.now() / 1_000) + 60;

                const immediateRejectCases = [
                    { label: 'garbage-token', extra: { resumeToken: Buffer.from('garbage') } },
                    { label: 'zero-read-time', extra: { readTime: { seconds: 0, nanos: 0 } } },
                    { label: 'negative-seconds', extra: { readTime: { seconds: -1, nanos: 0 } } },
                    { label: 'negative-nanos', extra: { readTime: { seconds: 1_700_000_000, nanos: -1 } } },
                    { label: 'overflow-nanos', extra: { readTime: { seconds: 1_700_000_000, nanos: 1_000_000_000 } } },
                ];

                await Promise.all(
                    immediateRejectCases.map(async ({ label, extra }) => {
                        const stream = await RawQueryListenStream.open(fs.firestore, `resume-err-${label}`);
                        try {
                            await stream.writeRequest({
                                database,
                                addTarget: {
                                    targetId: 1,
                                    query: proto,
                                    ...extra,
                                },
                            });
                            if (connection === 'JAVA EMULATOR') {
                                // Java emulator non-conformance: ignores invalid readTime/resumeToken and
                                // emits ADD -> RESET -> full snapshot instead of TargetChange(REMOVE, code = 3)
                                // like Cloud Firestore and the Rust emulator.
                                const batch = await stream.collectBatch();
                                expect(batch.addedTargets).toEqual([1]);
                                expect(batch.wasReset).toBe(true);
                                expect(batch.changedDocs.map(d => shortDocId(d.name ?? ''))).toEqual(['d1']);
                            } else {
                                const { beforeRemove, remove } = await stream.collectUntilRemove();
                                expect(beforeRemove.some(m => m.targetChange?.targetChangeType === 'ADD')).toBe(false);
                                expect(remove.targetIds).toEqual([1]);
                                expect(remove.cause?.code).toBe(3);

                                // Stream stays open after REMOVE and accepts a subsequent valid addTarget.
                                await time(30);
                                expect(stream.ended).toBe(false);
                                expect(stream.streamError).toBeUndefined();

                                await stream.writeRequest({
                                    database,
                                    addTarget: {
                                        targetId: 1,
                                        query: proto,
                                    },
                                });
                                const recovered = await stream.collectBatch();
                                expect(recovered.addedTargets).toEqual([1]);
                                expect(recovered.changedDocs.map(d => shortDocId(d.name ?? ''))).toEqual(['d1']);
                            }
                        } finally {
                            await stream.close();
                        }
                    }),
                );

                // Future readTime emits ADD -> NO_CHANGE -> REMOVE(code = 3) while keeping stream open.
                const futureStream = await RawQueryListenStream.open(fs.firestore, 'resume-future-rt');
                try {
                    await futureStream.writeRequest({
                        database,
                        addTarget: {
                            targetId: 1,
                            query: proto,
                            readTime: { seconds: futureSeconds, nanos: 0 },
                        },
                    });
                    if (connection === 'JAVA EMULATOR') {
                        // Java emulator non-conformance: ignores future readTime and emits ADD -> RESET ->
                        // full snapshot instead of ADD -> NO_CHANGE -> REMOVE(code = 3).
                        const batch = await futureStream.collectBatch();
                        expect(batch.addedTargets).toEqual([1]);
                        expect(batch.wasReset).toBe(true);
                        expect(batch.changedDocs.map(d => shortDocId(d.name ?? ''))).toEqual(['d1']);
                    } else {
                        const { beforeRemove, remove } = await futureStream.collectUntilRemove('future-rt-remove');
                        expect(beforeRemove[0]?.targetChange?.targetChangeType).toBe('ADD');
                        expect(beforeRemove.some(m => m.targetChange?.targetChangeType === 'NO_CHANGE')).toBe(true);
                        expect(remove.targetIds).toEqual([1]);
                        expect(remove.cause?.code).toBe(3);
                        expect(futureStream.ended).toBe(false);
                        expect(futureStream.streamError).toBeUndefined();

                        // Cloud retires targetId 1 after a future readTime ADD -> REMOVE sequence,
                        // whereas the Rust emulator resets the target slot and reuses targetId 1.
                        const recoverTargetId = connection === 'CLOUD FIRESTORE' ? 2 : 1;
                        await futureStream.writeRequest({
                            database,
                            addTarget: {
                                targetId: recoverTargetId,
                                query: proto,
                            },
                        });
                        // Future `readTime` pushes the stream watermark past `now`, so Cloud emits
                        // `ADD -> DocumentChange -> CURRENT` on target 2 without guaranteeing a stream-global `NO_CHANGE`.
                        const recovered = await futureStream.collectBatch({
                            label: 'future-rt-recover',
                            targetId: recoverTargetId,
                            stopOnCurrent: true,
                        });
                        expect(recovered.addedTargets).toEqual([recoverTargetId]);
                        expect(recovered.changedDocs.map(d => shortDocId(d.name ?? ''))).toEqual(['d1']);
                    }
                } finally {
                    await futureStream.close();
                }

                // Empty resumeToken falls back to full initial snapshot (both emulators emit
                // TargetChange(RESET), whereas Cloud Firestore omits RESET on initial snapshots).
                const emptyStream = await RawQueryListenStream.open(fs.firestore, 'resume-empty-token');
                try {
                    await emptyStream.writeRequest({
                        database,
                        addTarget: {
                            targetId: 1,
                            query: proto,
                            resumeToken: Buffer.alloc(0),
                        },
                    });
                    const batch = await emptyStream.collectBatch();
                    expect(batch.addedTargets).toEqual([1]);
                    expect(batch.wasReset).toBe(connection !== 'CLOUD FIRESTORE');
                    expect(batch.changedDocs.map(d => shortDocId(d.name ?? ''))).toEqual(['d1']);
                } finally {
                    await emptyStream.close();
                }
            },
            30_000,
        );

        test.concurrent(
            'resumes QueryTarget with resumeToken across no-change, update, create, filter-exit, delete, and live writes',
            async () => {
                const coll = subCollection();
                await Promise.all([
                    coll.doc('d1').set(writeData({ keep: true, v: 1 })),
                    coll.doc('d2').set(writeData({ keep: true, v: 2 })),
                ]);
                const q = coll.where('keep', '==', true);
                const proto = toRunQueryProto(q);
                const database = proto.parent.split('/documents')[0];

                const initStream = await RawQueryListenStream.open(fs.firestore, 'q-resume-init');
                let tok0: Uint8Array;
                try {
                    await initStream.writeRequest({ database, addTarget: { targetId: 1, query: proto } });
                    const init = await initStream.collectBatch();
                    expect(init.changedDocs.map(d => shortDocId(d.name ?? '')).sort()).toEqual(['d1', 'd2']);
                    assert(init.resumeToken && init.resumeToken.length > 0);
                    tok0 = init.resumeToken;
                } finally {
                    await initStream.close();
                }

                // (a) No changes -> no RESET, no DocumentChange, ExistenceFilter(count = 2), plus live
                //     in-place update on suppressed `d1` arrives incrementally.
                const noChangeStream = await RawQueryListenStream.open(fs.firestore, 'q-resume-noop');
                let tok1: Uint8Array;
                try {
                    await noChangeStream.writeRequest({
                        database,
                        addTarget: { targetId: 1, query: proto, resumeToken: tok0 },
                    });
                    const bNoChange = await noChangeStream.collectBatch();
                    expect(bNoChange.addedTargets).toEqual([1]);
                    if (connection === 'JAVA EMULATOR') {
                        // Java emulator non-conformance: ignores resumeToken and resets with full snapshot.
                        expect(bNoChange.wasReset).toBe(true);
                        expect(bNoChange.changedDocs.map(d => shortDocId(d.name ?? '')).sort()).toEqual(['d1', 'd2']);
                    } else {
                        expect(bNoChange.wasReset).toBe(false);
                        expect(bNoChange.changedDocs).toEqual([]);
                        expectExistenceFilterCount(bNoChange.existenceFilterCount, 2);
                    }

                    await coll.doc('d1').update({ v: 10 });
                    const liveUpdate = await noChangeStream.collectBatch({ requireChanges: true });
                    if (connection === 'JAVA EMULATOR') {
                        // Java emulator non-conformance: keeps sending RESET + full snapshot even on
                        // subsequent live updates after a resumeToken target.
                        expect(liveUpdate.wasReset).toBe(true);
                        expect(liveUpdate.changedDocs.map(d => shortDocId(d.name ?? '')).sort()).toEqual(['d1', 'd2']);
                        expect(liveUpdate.changedDocs.find(d => shortDocId(d.name ?? '') === 'd1')?.fields?.v?.integerValue).toBe('10');
                    } else {
                        expect(liveUpdate.wasReset).toBe(false);
                        expect(liveUpdate.changedDocs.map(d => shortDocId(d.name ?? ''))).toEqual(['d1']);
                        expect(liveUpdate.changedDocs[0].fields?.v?.integerValue).toBe('10');
                    }
                    assert(liveUpdate.resumeToken && liveUpdate.resumeToken.length > 0);
                    tok1 = liveUpdate.resumeToken;
                } finally {
                    await noChangeStream.close();
                }

                // (b) d2 updated while disconnected, d1 unchanged -> only d2 sent; subsequent live
                //     update on suppressed d1 still streams incrementally.
                await coll.doc('d2').update({ v: 20 });
                const updStream = await RawQueryListenStream.open(fs.firestore, 'q-resume-upd');
                let tok2: Uint8Array;
                try {
                    await updStream.writeRequest({
                        database,
                        addTarget: { targetId: 1, query: proto, resumeToken: tok1 },
                    });
                    const bUpd = await updStream.collectBatch();
                    if (connection === 'JAVA EMULATOR') {
                        // Java emulator non-conformance: ignores resumeToken and resets with full snapshot.
                        expect(bUpd.wasReset).toBe(true);
                        expect(bUpd.changedDocs.map(d => shortDocId(d.name ?? '')).sort()).toEqual(['d1', 'd2']);
                        expect(bUpd.changedDocs.find(d => shortDocId(d.name ?? '') === 'd2')?.fields?.v?.integerValue).toBe('20');
                    } else {
                        expect(bUpd.wasReset).toBe(false);
                        expect(bUpd.changedDocs.map(d => shortDocId(d.name ?? ''))).toEqual(['d2']);
                        expect(bUpd.changedDocs[0].fields?.v?.integerValue).toBe('20');
                        expectExistenceFilterCount(bUpd.existenceFilterCount, 2, !fs.enterprise);
                    }

                    await coll.doc('d1').update({ v: 11 });
                    const liveD1 = await updStream.collectBatch({ requireChanges: true });
                    if (connection === 'JAVA EMULATOR') {
                        // Java emulator non-conformance: keeps sending RESET + full snapshot even on
                        // subsequent live updates after a resumeToken target.
                        expect(liveD1.wasReset).toBe(true);
                        expect(liveD1.changedDocs.map(d => shortDocId(d.name ?? '')).sort()).toEqual(['d1', 'd2']);
                        expect(liveD1.changedDocs.find(d => shortDocId(d.name ?? '') === 'd1')?.fields?.v?.integerValue).toBe('11');
                    } else {
                        expect(liveD1.wasReset).toBe(false);
                        expect(liveD1.changedDocs.map(d => shortDocId(d.name ?? ''))).toEqual(['d1']);
                    }
                    assert(liveD1.resumeToken && liveD1.resumeToken.length > 0);
                    tok2 = liveD1.resumeToken;
                } finally {
                    await updStream.close();
                }

                // (c) d3 created while disconnected -> only d3 sent (no RESET).
                await coll.doc('d3').set(writeData({ keep: true, v: 30 }));
                const createStream = await RawQueryListenStream.open(fs.firestore, 'q-resume-create');
                let tok3: Uint8Array;
                try {
                    await createStream.writeRequest({
                        database,
                        addTarget: { targetId: 1, query: proto, resumeToken: tok2 },
                    });
                    const bCreate = await createStream.collectBatch();
                    if (connection === 'JAVA EMULATOR') {
                        // Java emulator non-conformance: ignores resumeToken and resets with full snapshot.
                        expect(bCreate.wasReset).toBe(true);
                        expect(bCreate.changedDocs.map(d => shortDocId(d.name ?? '')).sort()).toEqual(['d1', 'd2', 'd3']);
                    } else {
                        expect(bCreate.wasReset).toBe(false);
                        expect(bCreate.changedDocs.map(d => shortDocId(d.name ?? ''))).toEqual(['d3']);
                    }
                    assert(bCreate.resumeToken && bCreate.resumeToken.length > 0);
                    tok3 = bCreate.resumeToken;
                } finally {
                    await createStream.close();
                }

                // (d) d1 exits filter while disconnected -> Rust Standard emits ExistenceFilter(2) without
                //     RESET or removedTargetIds and Rust Enterprise emits DocumentChange(removedTargetIds: [1]);
                //     Cloud Firestore's Listen server emits DocumentChange(removedTargetIds: [1]) on
                //     incremental change-log replay or ExistenceFilter(2) on snapshot-diff fallback.
                await coll.doc('d1').update({ keep: false });
                const exitStream = await RawQueryListenStream.open(fs.firestore, 'q-resume-exit');
                let tok4: Uint8Array;
                try {
                    await exitStream.writeRequest({
                        database,
                        addTarget: { targetId: 1, query: proto, resumeToken: tok3 },
                    });
                    const bExit = await exitStream.collectBatch();
                    if (connection === 'JAVA EMULATOR') {
                        // Java emulator non-conformance: ignores resumeToken and resets with full snapshot.
                        expect(bExit.wasReset).toBe(true);
                        expect(bExit.changedDocs.map(d => shortDocId(d.name ?? '')).sort()).toEqual(['d2', 'd3']);
                    } else {
                        expect(bExit.wasReset).toBe(false);
                        expect(bExit.changedDocs).toEqual([]);
                        if (connection === 'RUST EMULATOR') {
                            if (fs.enterprise) {
                                expect(bExit.removedDocsViaChange.map(d => shortDocId(d.name ?? ''))).toEqual(['d1']);
                            } else {
                                expect(bExit.removedDocsViaChange).toEqual([]);
                                expect(bExit.existenceFilterCount).toBe(2);
                            }
                        } else {
                            expect(bExit.removedDocsViaChange.length > 0 || bExit.existenceFilterCount !== undefined).toBeTrue();
                            if (bExit.removedDocsViaChange.length > 0) {
                                expect(bExit.removedDocsViaChange.map(d => shortDocId(d.name ?? ''))).toEqual(['d1']);
                            }
                            if (bExit.existenceFilterCount !== undefined) {
                                expect(bExit.existenceFilterCount).toBe(2);
                            }
                        }
                    }
                    assert(bExit.resumeToken && bExit.resumeToken.length > 0);
                    tok4 = bExit.resumeToken;
                } finally {
                    await exitStream.close();
                }

                // (e) d3 deleted while disconnected -> ExistenceFilter(count: 1) (or DocumentDelete(['d3'])
                //     via Cloud Firestore's Listen server incremental change-log replay) without RESET.
                await coll.doc('d3').delete();
                const delStream = await RawQueryListenStream.open(fs.firestore, 'q-resume-delete');
                try {
                    await delStream.writeRequest({
                        database,
                        addTarget: { targetId: 1, query: proto, resumeToken: tok4 },
                    });
                    const bDel = await delStream.collectBatch();
                    if (connection === 'JAVA EMULATOR') {
                        // Java emulator non-conformance: ignores resumeToken and resets with full snapshot.
                        expect(bDel.wasReset).toBe(true);
                        expect(bDel.changedDocs.map(d => shortDocId(d.name ?? ''))).toEqual(['d2']);
                    } else {
                        expect(bDel.wasReset).toBe(false);
                        expect(bDel.changedDocs).toEqual([]);
                        if (connection === 'RUST EMULATOR') {
                            expect(bDel.existenceFilterCount).toBe(1);
                        } else {
                            expect(bDel.deletedDocs.length > 0 || bDel.existenceFilterCount !== undefined).toBeTrue();
                            if (bDel.deletedDocs.length > 0) {
                                expect(bDel.deletedDocs.map(shortDocId)).toEqual(['d3']);
                            }
                            if (bDel.existenceFilterCount !== undefined) {
                                expect(bDel.existenceFilterCount).toBe(1);
                            }
                        }
                    }
                } finally {
                    await delStream.close();
                }
            },
            30_000,
        );

        test.concurrent(
            'resumes ordered limit(2) QueryTarget with RESET on both non-evicting and evicting additions',
            async () => {
                const coll = subCollection();
                await Promise.all([coll.doc('d1').set(writeData({ v: 1 })), coll.doc('d2').set(writeData({ v: 2 }))]);
                const q = coll.orderBy('v', 'asc').limit(2);
                const proto = toRunQueryProto(q);
                const database = proto.parent.split('/documents')[0];

                const initStream = await RawQueryListenStream.open(fs.firestore, 'q-limit-init');
                let tokLim: Uint8Array;
                try {
                    await initStream.writeRequest({ database, addTarget: { targetId: 1, query: proto } });
                    const init = await initStream.collectBatch();
                    expect(init.changedDocs.map(d => shortDocId(d.name ?? ''))).toEqual(['d1', 'd2']);
                    assert(init.resumeToken && init.resumeToken.length > 0);
                    tokLim = init.resumeToken;
                } finally {
                    await initStream.close();
                }

                // Adding d3(v=3) keeps [d1, d2] in window and unconditionally emits RESET with [d1, d2].
                await coll.doc('d3').set(writeData({ v: 3 }));
                const keepStream = await RawQueryListenStream.open(fs.firestore, 'q-limit-keep');
                try {
                    await keepStream.writeRequest({
                        database,
                        addTarget: { targetId: 1, query: proto, resumeToken: tokLim },
                    });
                    const bKeep = await keepStream.collectBatch();
                    expect(bKeep.wasReset).toBe(true);
                    expect(bKeep.changedDocs.map(d => shortDocId(d.name ?? ''))).toEqual(['d1', 'd2']);
                } finally {
                    await keepStream.close();
                }

                // Adding d0(v=0) evicts d2 -> RESET with [d0, d1].
                await coll.doc('d0').set(writeData({ v: 0 }));
                const evictStream = await RawQueryListenStream.open(fs.firestore, 'q-limit-evict');
                try {
                    await evictStream.writeRequest({
                        database,
                        addTarget: { targetId: 1, query: proto, resumeToken: tokLim },
                    });
                    const bEvict = await evictStream.collectBatch();
                    expect(bEvict.wasReset).toBe(true);
                    expect(bEvict.changedDocs.map(d => shortDocId(d.name ?? ''))).toEqual(['d0', 'd1']);
                } finally {
                    await evictStream.close();
                }
            },
            30_000,
        );

        test.concurrent(
            'resumes QueryTarget from historical readTime and streams subsequent live writes',
            async () => {
                const coll = subCollection();
                const tBefore = (await coll.get()).readTime;
                await coll.doc('d1').set(writeData({ v: 1 }));
                const { writeTime: tAfterD2 } = await coll.doc('d2').set(writeData({ v: 2 }));
                await coll.doc('d1').delete();

                const proto = toRunQueryProto(coll);
                const database = proto.parent.split('/documents')[0];

                // Historical readTime before writes: Cloud Standard & Rust emit only currently
                // matching d2, whereas Cloud Enterprise replays d1's create + delete log (`docs`
                // converges to ['d2']).
                const beforeStream = await RawQueryListenStream.open(fs.firestore, 'q-rt-before');
                try {
                    await beforeStream.writeRequest({
                        database,
                        addTarget: { targetId: 1, query: proto, readTime: toProtoTimestamp(tBefore) },
                    });
                    const bBefore = await beforeStream.collectBatch();
                    // Java emulator non-conformance: ignores historical readTime and emits RESET.
                    expect(bBefore.wasReset).toBe(connection === 'JAVA EMULATOR');
                    expect(bBefore.docs.map(d => shortDocId(d.name ?? ''))).toEqual(['d2']);
                } finally {
                    await beforeStream.close();
                }

                // Historical readTime at tAfterD2 -> suppresses unchanged d2, signals deletion via
                // ExistenceFilter(1) (or DocumentDelete on Cloud Enterprise), and streams
                // subsequent live update to d2 incrementally.
                const lateStream = await RawQueryListenStream.open(fs.firestore, 'q-rt-late');
                try {
                    await lateStream.writeRequest({
                        database,
                        addTarget: { targetId: 1, query: proto, readTime: toProtoTimestamp(tAfterD2) },
                    });
                    const bLate = await lateStream.collectBatch();
                    if (connection === 'JAVA EMULATOR') {
                        // Java emulator non-conformance: ignores historical readTime and emits RESET with
                        // the full current snapshot instead of suppressing unchanged d2.
                        expect(bLate.wasReset).toBe(true);
                        expect(bLate.changedDocs.map(d => shortDocId(d.name ?? ''))).toEqual(['d2']);
                    } else {
                        expect(bLate.wasReset).toBe(false);
                        expect(bLate.changedDocs).toEqual([]);
                        expectExistenceFilterCount(bLate.existenceFilterCount, 1);
                    }

                    await coll.doc('d2').update({ v: 200 });
                    const live = await lateStream.collectBatch({ requireChanges: true });
                    // Java emulator non-conformance: keeps emitting RESET on live updates after a
                    // readTime target instead of streaming incremental deltas.
                    expect(live.wasReset).toBe(connection === 'JAVA EMULATOR');
                    expect(live.changedDocs.map(d => shortDocId(d.name ?? ''))).toEqual(['d2']);
                    expect(live.changedDocs[0].fields?.v?.integerValue).toBe('200');
                } finally {
                    await lateStream.close();
                }
            },
            30_000,
        );

        notImplementedInJava ||
            test.concurrent(
                'supports resumeToken and historical readTime on findNearest QueryTarget',
                async () => {
                    const coll = subCollection();
                    await Promise.all([
                        coll.doc('v1').set(writeData({ embedding: FieldValue.vector([1, 0]) })),
                        coll.doc('v2').set(writeData({ embedding: FieldValue.vector([0, 1]) })),
                    ]);
                    const vq: VectorQuery = coll.findNearest({
                        vectorField: 'embedding',
                        queryVector: [1, 0],
                        limit: 2,
                        distanceMeasure: 'EUCLIDEAN',
                        distanceResultField: 'dist',
                    });
                    const proto = toRunQueryProto(vq);
                    const database = proto.parent.split('/documents')[0];

                    const initStream = await RawQueryListenStream.open(fs.firestore, 'q-vec-init');
                    let tokVec: Uint8Array;
                    let rtInit: { seconds?: number | string; nanos?: number };
                    try {
                        await initStream.writeRequest({ database, addTarget: { targetId: 1, query: proto } });
                        const init = await initStream.collectBatch();
                        expect(init.changedDocs.map(d => shortDocId(d.name ?? ''))).toEqual(['v1', 'v2']);
                        assert(init.resumeToken && init.resumeToken.length > 0);
                        assert(init.readTime);
                        tokVec = init.resumeToken;
                        rtInit = init.readTime;
                    } finally {
                        await initStream.close();
                    }

                    // No changes -> 0 doc changes, no RESET.
                    const noopStream = await RawQueryListenStream.open(fs.firestore, 'q-vec-noop');
                    try {
                        await noopStream.writeRequest({
                            database,
                            addTarget: { targetId: 1, query: proto, resumeToken: tokVec },
                        });
                        const bNoop = await noopStream.collectBatch();
                        expect(bNoop.wasReset).toBe(false);
                        expect(bNoop.changedDocs).toEqual([]);
                        expectExistenceFilterCount(bNoop.existenceFilterCount, 2);
                    } finally {
                        await noopStream.close();
                    }

                    // Add closer v3 -> resume with token delivers v3 without RESET.
                    await coll.doc('v3').set(writeData({ embedding: FieldValue.vector([1, 0.1]) }));
                    const addStream = await RawQueryListenStream.open(fs.firestore, 'q-vec-add');
                    try {
                        await addStream.writeRequest({
                            database,
                            addTarget: { targetId: 1, query: proto, resumeToken: tokVec },
                        });
                        const bAdd = await addStream.collectBatch();
                        expect(bAdd.wasReset).toBe(false);
                        expect(bAdd.changedDocs.map(d => shortDocId(d.name ?? ''))).toEqual(['v3']);
                        if (connection === 'RUST EMULATOR') {
                            expect(bAdd.changedDocs[0].fields?.dist?.doubleValue).toBeCloseTo(0.1, 6);
                            if (!fs.enterprise) {
                                expect(bAdd.existenceFilterCount).toBe(2);
                            }
                        } else {
                            // Cloud Firestore's Listen server (incremental change-log replay vs.
                            // snapshot-diff fallback) omits dist and ExistenceFilter on change-log hits.
                            if (bAdd.changedDocs[0].fields?.dist?.doubleValue !== undefined) {
                                expect(bAdd.changedDocs[0].fields.dist.doubleValue).toBeCloseTo(0.1, 6);
                            }
                            if (bAdd.existenceFilterCount !== undefined) {
                                expect(bAdd.existenceFilterCount).toBe(2);
                            }
                        }
                    } finally {
                        await addStream.close();
                    }

                    // Historical readTime at rtInit also replays v3 without RESET.
                    const histStream = await RawQueryListenStream.open(fs.firestore, 'q-vec-hist');
                    try {
                        await histStream.writeRequest({
                            database,
                            addTarget: { targetId: 1, query: proto, readTime: rtInit },
                        });
                        const bHist = await histStream.collectBatch();
                        expect(bHist.wasReset).toBe(false);
                        expect(bHist.changedDocs.map(d => shortDocId(d.name ?? ''))).toEqual(['v3']);
                    } finally {
                        await histStream.close();
                    }
                },
                30_000,
            );
    });

    function subCollection(coll = fs.collection) {
        return coll.doc().collection('collection');
    }
});

interface RawTargetChange {
    targetChangeType?: 'NO_CHANGE' | 'ADD' | 'REMOVE' | 'CURRENT' | 'RESET';
    targetIds?: number[];
    cause?: { code?: number; message?: string };
    resumeToken?: Uint8Array;
    readTime?: { seconds?: number | string; nanos?: number };
}

interface RawListenResponse {
    targetChange?: RawTargetChange;
    documentChange?: {
        document?: RawDocument;
        targetIds?: number[];
        removedTargetIds?: number[];
    };
    documentDelete?: { document?: string };
    documentRemove?: { document?: string };
    filter?: { targetId?: number; count?: number };
}

interface RawListenBatch {
    addedTargets: number[];
    wasReset: boolean;
    /** Target snapshot documents accumulated in this batch (cleared on RESET). */
    docs: RawDocument[];
    /** Individual DocumentChange events delivered for `targetId` (includes incremental updates). */
    changedDocs: RawDocument[];
    removedDocsViaChange: RawDocument[];
    deletedDocs: string[];
    existenceFilterCount?: number;
    readTime?: { seconds?: number | string; nanos?: number };
    resumeToken?: Uint8Array;
}

interface RawBidiDuplexStream extends EventEmitter {
    write(req: object, encoding?: BufferEncoding, cb?: (err?: Error | null) => void): boolean;
    resume(): this;
    end(): void;
}

interface InternalListenFirestore {
    initializeIfNeeded(tag: string): Promise<void>;
    createCallOptions(methodName: string): object;
    _clientPool: {
        run<T>(
            tag: string,
            requiresGrpc: boolean,
            fn: (gapicClient: { listen(opts: object): RawBidiDuplexStream }) => Promise<T>,
        ): Promise<T>;
    };
}

function shortDocId(name: string): string {
    const parts = name.split('/');
    return parts[parts.length - 1];
}

function toProtoTimestamp(ts: Timestamp): { seconds: number; nanos: number } {
    return { seconds: ts.seconds, nanos: ts.nanoseconds };
}

class RawQueryListenStream {
    private readonly queue: RawListenResponse[] = [];
    private readonly waiters: Array<{ resolve: (msg: RawListenResponse) => void; reject: (err: Error) => void }> = [];
    private stream: RawBidiDuplexStream | undefined;
    private readonly poolRunPromise: Promise<void>;
    private closeLifetime: (() => void) | undefined;
    private closed = false;
    private isCurrent = false;
    ended = false;
    streamError: Error | undefined;

    private constructor(
        private readonly firestore: Firestore,
        private readonly tag: string,
        onReady: (listener: RawQueryListenStream) => void,
        onOpenError: (err: Error) => void,
    ) {
        const client = this.firestore as unknown as InternalListenFirestore;
        const callOptions = client.createCallOptions('listen');
        this.poolRunPromise = client._clientPool
            .run(this.tag, true, async gapicClient => {
                const stream = gapicClient.listen(callOptions);
                this.stream = stream;
                let settledLifetime = false;
                let resolveLifetime!: () => void;
                const lifetime = new Promise<void>(resolve => {
                    resolveLifetime = resolve;
                });
                const finishLifetime = () => {
                    if (!settledLifetime) {
                        settledLifetime = true;
                        resolveLifetime();
                    }
                };
                this.closeLifetime = finishLifetime;

                stream.on('data', (chunk: unknown) => {
                    this.pushMessage(chunk as RawListenResponse);
                });
                stream.on('error', (err: unknown) => {
                    const normalized = err instanceof Error ? err : new Error(String(err));
                    this.streamError = normalized;
                    this.failWaiters(normalized);
                    finishLifetime();
                });
                stream.on('end', () => {
                    this.ended = true;
                    this.failWaiters(new Error('Listen stream ended unexpectedly'));
                    finishLifetime();
                });
                stream.on('close', () => {
                    this.ended = true;
                    finishLifetime();
                });
                stream.resume();
                onReady(this);
                await lifetime;
            })
            .catch((err: unknown) => {
                const normalized = err instanceof Error ? err : new Error(String(err));
                this.streamError = normalized;
                this.failWaiters(normalized);
                onOpenError(normalized);
            });
    }

    static async open(firestore: Firestore, tag: string): Promise<RawQueryListenStream> {
        const client = firestore as unknown as InternalListenFirestore;
        await client.initializeIfNeeded(tag);
        return new Promise<RawQueryListenStream>((resolve, reject) => {
            new RawQueryListenStream(
                firestore,
                tag,
                listener => resolve(listener),
                err => reject(err),
            );
        });
    }

    private pushMessage(msg: RawListenResponse): void {
        const waiter = this.waiters.shift();
        if (waiter) {
            waiter.resolve(msg);
        } else {
            this.queue.push(msg);
        }
    }

    private failWaiters(err: Error): void {
        while (this.waiters.length > 0) {
            this.waiters.shift()?.reject(err);
        }
    }

    async writeRequest(req: object): Promise<void> {
        const stream = this.stream;
        if (!stream) {
            throw new Error('Listen stream is not open');
        }
        await new Promise<void>((resolve, reject) => {
            stream.write(req, 'utf8', err => {
                if (err) {
                    reject(err);
                } else {
                    resolve();
                }
            });
        });
    }

    private async nextMessage(timeoutMs = 8_000, context = 'nextMessage'): Promise<RawListenResponse> {
        const queued = this.queue.shift();
        if (queued) return queued;
        if (this.streamError) throw this.streamError;
        if (this.ended) throw new Error('Listen stream already ended');
        return new Promise<RawListenResponse>((resolve, reject) => {
            const timer = setTimeout(() => {
                const idx = this.waiters.findIndex(w => w.resolve === wrappedResolve);
                if (idx >= 0) this.waiters.splice(idx, 1);
                reject(new Error(`Timed out waiting for Listen response (${this.tag}:${context})`));
            }, timeoutMs);
            const wrappedResolve = (msg: RawListenResponse) => {
                clearTimeout(timer);
                resolve(msg);
            };
            const wrappedReject = (err: Error) => {
                clearTimeout(timer);
                reject(err);
            };
            this.waiters.push({ resolve: wrappedResolve, reject: wrappedReject });
        });
    }

    async collectUntilRemove(
        context = 'collectUntilRemove',
        timeoutMs = 8_000,
    ): Promise<{ beforeRemove: RawListenResponse[]; remove: RawTargetChange }> {
        const beforeRemove: RawListenResponse[] = [];
        for (;;) {
            const msg = await this.nextMessage(timeoutMs, `${context} (received ${beforeRemove.length} msgs)`);
            if (msg.targetChange?.targetChangeType === 'REMOVE') {
                return { beforeRemove, remove: msg.targetChange };
            }
            beforeRemove.push(msg);
        }
    }

    async collectBatch(options?: {
        /** Wait until at least one doc mutation, removal, deletion, or RESET arrives before returning. */
        requireChanges?: boolean;
        /** Return immediately on CURRENT when NO_CHANGE may not follow (e.g. after future readTime). */
        stopOnCurrent?: boolean;
        timeoutMs?: number;
        label?: string;
        targetId?: number;
    }): Promise<RawListenBatch> {
        const requireChanges = options?.requireChanges ?? false;
        const timeoutMs = options?.timeoutMs ?? 8_000;
        const label = options?.label ?? 'collectBatch';
        const targetId = options?.targetId ?? 1;
        const docsMap = new Map<string, RawDocument>();
        const batch: RawListenBatch = {
            addedTargets: [],
            wasReset: false,
            docs: [],
            changedDocs: [],
            removedDocsViaChange: [],
            deletedDocs: [],
        };
        let dirty = false;
        if (!requireChanges) {
            this.isCurrent = false;
        }
        for (;;) {
            const msg = await this.nextMessage(timeoutMs, label);
            if (msg.targetChange) {
                const tc = msg.targetChange;
                if (tc.cause) {
                    throw new Error(
                        `Unexpected TargetChange(${tc.targetChangeType ?? 'UNKNOWN'}) code=${String(tc.cause.code)}: ${tc.cause.message ?? ''}`,
                    );
                }
                const noTargets = !tc.targetIds || tc.targetIds.length === 0;
                const matchesTargetNoChange = noTargets || (tc.targetIds?.includes(targetId) ?? false);
                if (tc.targetChangeType === 'ADD') {
                    batch.addedTargets.push(...(tc.targetIds ?? []));
                } else if (tc.targetChangeType === 'RESET') {
                    this.isCurrent = false;
                    batch.wasReset = true;
                    docsMap.clear();
                    dirty = true;
                } else if (tc.targetChangeType === 'CURRENT') {
                    this.isCurrent = true;
                    if (tc.readTime) batch.readTime = tc.readTime;
                    if (tc.resumeToken && tc.resumeToken.length > 0) batch.resumeToken = tc.resumeToken;
                    if (options?.stopOnCurrent && (!requireChanges || dirty)) {
                        batch.docs = Array.from(docsMap.values());
                        return batch;
                    }
                } else if (tc.targetChangeType === 'NO_CHANGE' && matchesTargetNoChange && this.isCurrent && (!requireChanges || dirty)) {
                    if (tc.readTime) batch.readTime = tc.readTime;
                    if (tc.resumeToken && tc.resumeToken.length > 0) batch.resumeToken = tc.resumeToken;
                    batch.docs = Array.from(docsMap.values());
                    return batch;
                }
            } else if (msg.documentChange?.document) {
                const doc = msg.documentChange.document;
                const docName = doc.name ?? '';
                const targetIds = msg.documentChange.targetIds ?? [];
                const removedTargetIds = msg.documentChange.removedTargetIds ?? [];
                if (targetIds.includes(targetId)) {
                    batch.changedDocs.push(doc);
                    if (docName) docsMap.set(docName, doc);
                    dirty = true;
                } else if (removedTargetIds.includes(targetId)) {
                    batch.removedDocsViaChange.push(doc);
                    if (docName) docsMap.delete(docName);
                    dirty = true;
                }
            } else if (msg.documentDelete?.document || msg.documentRemove?.document) {
                const name = (msg.documentDelete?.document ?? msg.documentRemove?.document) as string;
                batch.deletedDocs.push(name);
                docsMap.delete(name);
                dirty = true;
            } else if (msg.filter) {
                batch.existenceFilterCount = msg.filter.count;
            }
        }
    }

    async close(): Promise<void> {
        if (this.closed) return;
        this.closed = true;
        this.stream?.end();
        await Promise.race([this.poolRunPromise, time(1_000)]);
        this.closeLifetime?.();
        await this.poolRunPromise;
    }
}

function listen<T = DocumentData>(query: Query, options?: { transform?: (snap: QuerySnapshot) => T[] }) {
    const snapshot$ = fromEventPattern<QuerySnapshot>(value$ =>
        query.onSnapshot(
            snapshot => value$.set(snapshot),
            err => value$.setError(err),
        ),
    );

    const document$ = snapshot$.map(snap => {
        if (options?.transform) {
            return options.transform(snap);
        }
        return snap.docs
            .map(doc => readData(doc.data()))
            .map(({ included, ...rest }) => {
                expect(included).toBeTrue();
                return omit(rest, ['number']) as T;
            });
    });
    const queryResults: T[][] = [];
    return {
        // Start listening:
        stop: document$.react(docs => queryResults.push(docs)),
        queryResults,
        getCurrent: () => document$.toPromise(),
        getNext: () =>
            Promise.race([
                document$.toPromise({ skipFirst: true }),
                time(1000).then(() => Promise.reject(`Timeout after ${queryResults.length} total snapshots.`)),
            ]),
    };
}
async function update(docs: DocumentReference[], data: DocumentData) {
    return Promise.all(docs.map(ref => ref.update(data)));
}
