import * as functions from 'firebase-functions';
import * as admin from 'firebase-admin';

admin.initializeApp();
const db = admin.firestore();

interface SyncOperation {
  queueId: string;
  entityType: 'students' | 'teachers' | 'sponsors' | 'income' | 'expenses' | 'madrasa';
  entityId: string;
  operation: 'INSERT' | 'UPDATE' | 'DELETE';
  payload: Record<string, unknown>;
  createdAt: string;
}

/**
 * Health check endpoint for backend
 */
export const healthCheck = functions.https.onRequest((req, res) => {
  res.status(200).json({ status: 'ok', service: 'madrasa-backend', timestamp: new Date().toISOString() });
});

/**
 * Idempotent batch sync handler for mobile client queue
 * Ensures financial invariants and audit consistency across multi-tenant madrasas
 */
export const processSyncQueue = functions.https.onCall(async (data, context) => {
  if (!context.auth) {
    throw new functions.https.HttpsError(
      'unauthenticated',
      'User must be authenticated to process sync queue.'
    );
  }

  const { madrasaId, operations } = data as { madrasaId: string; operations: SyncOperation[] };
  if (!madrasaId || !Array.isArray(operations)) {
    throw new functions.https.HttpsError(
      'invalid-argument',
      'madrasaId and operations array are required.'
    );
  }

  const batch = db.batch();
  const serverTimestamp = admin.firestore.FieldValue.serverTimestamp();
  let committedCount = 0;

  for (const op of operations) {
    const docRef = db
      .collection('organizations')
      .doc(madrasaId)
      .collection(op.entityType)
      .doc(op.entityId);

    // Financial invariant check: negative transactions strictly rejected
    if (op.entityType === 'income' || op.entityType === 'expenses') {
      const amount = Number(op.payload.amount);
      if (isNaN(amount) || amount <= 0) {
        throw new functions.https.HttpsError(
          'invalid-argument',
          `Financial invariant violation: ${op.entityType} amount must be > 0.`
        );
      }
    }

    if (op.operation === 'DELETE') {
      batch.delete(docRef);
    } else {
      // Idempotent set with merge to guarantee resilience across retries
      batch.set(
        docRef,
        {
          ...op.payload,
          id: op.entityId,
          madrasaId,
          _lastSyncedAt: serverTimestamp,
          _syncQueueId: op.queueId,
        },
        { merge: true }
      );
    }

    committedCount++;
  }

  await batch.commit();

  return {
    success: true,
    processedCount: committedCount,
    madrasaId,
    timestamp: new Date().toISOString(),
  };
});

/**
 * Compliance: Account Deletion (Apple Guideline 5.1.1(v) & Google Play)
 */
export const deleteUserAccount = functions.https.onCall(async (data, context) => {
  if (!context.auth) {
    throw new functions.https.HttpsError(
      'unauthenticated',
      'User must be authenticated to delete account.'
    );
  }

  const uid = context.auth.uid;
  await admin.auth().deleteUser(uid);
  return { success: true, message: 'Account deleted successfully.' };
});
