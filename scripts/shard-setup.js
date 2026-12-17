/**
 * Shards the jobs collection by tenant_id. Run once against a mongos router:
 *   MONGO_URL=mongodb://localhost:27017 npm run shard:setup
 */
import { connectDb } from '../src/core/db.js';
import { config } from '../src/config.js';

const { client, db } = await connectDb();
try {
  const admin = client.db('admin');
  if ((await admin.command({ hello: 1 })).msg !== 'isdbgrid') {
    throw new Error('MONGO_URL must point at a mongos router');
  }
  await admin.command({ enableSharding: config.mongoDb });
  await db.collection('jobs').createIndex({ tenant_id: 1 });
  await admin.command({ shardCollection: `${config.mongoDb}.jobs`, key: { tenant_id: 1 } });
  console.log(`${config.mongoDb}.jobs is now sharded by tenant_id`);
} finally {
  await client.close();
}
