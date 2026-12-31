import { deleteApp, initializeApp } from 'firebase/app';
import {
    addDoc,
    arrayUnion,
    collection,
    connectFirestoreEmulator,
    deleteDoc,
    doc,
    getFirestore,
    increment,
    runTransaction,
    serverTimestamp,
    setDoc,
    setLogLevel,
    terminate,
    updateDoc,
    writeBatch,
} from 'firebase/firestore';
import { connection, databasePath, editions, readDataRef, writeData } from './utils';

// The client SDK is subject to the security rules of the Cloud project, so these tests only run against emulators.
const describeEmulator = connection === 'CLOUD FIRESTORE' ? describe.skip : describe;

describeEmulator.each(editions)('$description', fs => {
    // The client SDK logs every rejected write as a warning.
    setLogLevel('error');
    const projectId = databasePath(fs.firestore).split('/')[1];
    const app = initializeApp({ projectId, apiKey: 'fake' }, `writes-${fs.firestore.databaseId}`);
    const db = getFirestore(app, fs.firestore.databaseId);

    beforeAll(() => {
        const { hostname, port } = new URL(`http://${process.env.FIRESTORE_EMULATOR_HOST}`);
        connectFirestoreEmulator(db, hostname, Number(port));
    });

    afterAll(async () => {
        await terminate(db);
        await deleteApp(app);
    });

    /** The same new document for the client SDK (`ref`) and the server SDK (`server`). */
    function newDoc() {
        const server = fs.collection.doc();
        return { server, ref: doc(db, server.path) };
    }

    async function exists({ server }: ReturnType<typeof newDoc>) {
        return (await server.get()).exists;
    }

    describe('Write stream', () => {
        test('setDoc, merge, updateDoc, addDoc and deleteDoc', async () => {
            const { server, ref } = newDoc();
            await setDoc(ref, { ...data(), n: 1, list: ['a'] });
            await setDoc(ref, { list: arrayUnion('b') }, { merge: true });
            await updateDoc(ref, { 'n': increment(2), 'nested.at': serverTimestamp() });
            expect(await readDataRef(server)).toEqual({ n: 3, list: ['a', 'b'], nested: { at: (await server.get()).updateTime } });

            await deleteDoc(ref);
            expect((await server.get()).exists).toBeFalse();

            const added = await addDoc(collection(db, fs.collection.path), { ...data(), added: true });
            expect(await readDataRef(fs.collection.doc(added.id))).toEqual({ added: true });
        });

        test('rejects a failing write and keeps working', async () => {
            const { server, ref } = newDoc();
            await expect(updateDoc(ref, { n: 1 })).rejects.toMatchObject({ code: 'not-found' });
            await setDoc(ref, { ...data(), n: 1 });
            expect(await readDataRef(server)).toEqual({ n: 1 });
        });

        test('writeBatch is atomic', async () => {
            const [a, b, missing] = [newDoc(), newDoc(), newDoc()];
            await writeBatch(db)
                .set(a.ref, { ...data(), n: 1 })
                .set(b.ref, { ...data(), n: 2 })
                .commit();
            expect(await readDataRef(a.server)).toEqual({ n: 1 });
            expect(await readDataRef(b.server)).toEqual({ n: 2 });

            const failing = writeBatch(db).delete(a.ref).update(missing.ref, { n: 3 });
            await expect(failing.commit()).rejects.toMatchObject({ code: 'not-found' });
            expect(await exists(a)).toBeTrue();
        });

        test('applies many unawaited writes in order', async () => {
            const { server, ref } = newDoc();
            await setDoc(ref, { ...data(), seen: [] });
            const order = Array.from({ length: 30 }, (_, i) => i);
            await Promise.all(order.map(i => updateDoc(ref, { seen: arrayUnion(i) })));
            expect(await readDataRef(server)).toEqual({ seen: order });
        });
    });

    describe('runTransaction', () => {
        test('creates a missing document and updates an existing one', async () => {
            const { server, ref } = newDoc();
            for (const n of [1, 2]) {
                await runTransaction(db, async txn => {
                    const snap = await txn.get(ref);
                    expect(snap.exists()).toBe(n > 1);
                    txn.set(ref, { ...data(), n: (snap.data()?.['n'] ?? 0) + 1 });
                });
                expect(await readDataRef(server)).toEqual({ n });
            }
        });

        test('succeeds when documents are only read', async () => {
            const [present, missing] = [newDoc(), newDoc()];
            await setDoc(present.ref, { ...data(), n: 1 });
            const read = await runTransaction(db, async txn => {
                expect((await txn.get(missing.ref)).exists()).toBeFalse();
                return (await txn.get(present.ref)).data();
            });
            expect(read).toMatchObject({ n: 1 });
            expect(await exists(missing)).toBeFalse();
        });

        test('retries when a document it only read has changed', async () => {
            const [read, written] = [newDoc(), newDoc()];
            await setDoc(read.ref, { ...data(), n: 1 });
            let attempts = 0;
            await runTransaction(db, async txn => {
                attempts++;
                const n = (await txn.get(read.ref)).data()?.['n'];
                if (attempts === 1) await read.server.update({ n: 2 });
                txn.set(written.ref, { ...data(), n });
            });
            expect(attempts).toBe(2);
            expect(await readDataRef(written.server)).toEqual({ n: 2 });
        });
    });
});

/** `writeData()` for the client SDK, which has its own `Timestamp` class. */
function data() {
    return { ttl: (writeData()['ttl'] as { toDate(): Date }).toDate() };
}
