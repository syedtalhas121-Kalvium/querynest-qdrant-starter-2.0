
import { QdrantClient } from '@qdrant/js-client-rest';
import { db } from './db.js';
import { embed } from './embed.js';

const qdrant = new QdrantClient({
  url: process.env.QDRANT_URL!,
  apiKey: process.env.QDRANT_API_KEY,
});

const COLLECTION = 'querynest_posts';

/**
 * Creates the Qdrant collection and payload indexes.
 */
export async function ensureCollection() {
  const exists = await qdrant.collectionExists(COLLECTION);

  if (!exists.exists) {
    await qdrant.createCollection(COLLECTION, {
      vectors: {
        size: 1536,
        distance: 'Cosine',
      },
      hnsw_config: {
        m: 16,
        ef_construct: 128,
      },
    });
  }

  // Create payload indexes.
  await qdrant.createPayloadIndex(COLLECTION, {
    field_name: 'status',
    field_schema: 'keyword',
    wait: true,
  });

  await qdrant.createPayloadIndex(COLLECTION, {
    field_name: 'community_id',
    field_schema: 'integer',
    wait: true,
  });
}

/**
 * Migrates PostgreSQL posts into Qdrant in batches.
 */
export async function migratePosts() {
  await ensureCollection();

  const BATCH = 500;
  let offset = 0;

  while (true) {
    const { rows } = await db.query(
      `SELECT
         pe.id,
         pe.embedding,
         p.id AS post_id,
         p.status,
         p.community_id,
         p.author_id,
         p.language
       FROM posts_embeddings pe
       JOIN posts p ON p.id = pe.post_id
       ORDER BY pe.id
       LIMIT $1 OFFSET $2`,
      [BATCH, offset]
    );

    if (rows.length === 0) break;

    const points = rows.map((row: any) => ({
      id: Number(row.id),
      vector: Array.isArray(row.embedding)
        ? row.embedding
        : JSON.parse(row.embedding),
      payload: {
        post_id: Number(row.post_id),
        status: row.status,
        community_id: Number(row.community_id),
        author_id: Number(row.author_id),
        language: row.language,
      },
    }));

    await qdrant.upsert(COLLECTION, {
      wait: true,
      points,
    });

    offset += rows.length;
    console.log(`Migrated ${offset} points`);
  }
}

/**
 * Runs filtered semantic search.
 */
export async function filteredSearch(
  query: string,
  communityId: number,
  limit = 10
) {
  const qVec = await embed(query);

  const results = await qdrant.query(COLLECTION, {
    query: qVec,
    limit,
    filter: {
      must: [
        { key: 'status', match: { value: 'published' } },
        { key: 'community_id', match: { value: communityId } },
        { key: 'language', match: { value: 'en' } },
      ],
    },
    with_payload: true,
  });

  return results.points.map((r) => ({
    postId: (r.payload as any)?.post_id as number,
    score: Number(r.score.toFixed(4)),
    status: (r.payload as any)?.status,
    communityId: (r.payload as any)?.community_id,
  }));
}
