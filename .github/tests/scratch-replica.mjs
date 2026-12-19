import { AdminClient, HelloVerifier, replicaUrl } from '../../sdk-ts/dist/index.js';
import { serve } from '../../sdk-ts/dist/node/index.js';

const admin = new AdminClient('http://gateway:8001', 'scratch-replica');
const registration = await admin.register(
  'scratch-smoke',
  '1.0.0',
  {
    routes: [
      {
        name: 'scratch-smoke',
        path_prefix: '/scratch-smoke',
        replica_groups: [{ name: 'smoke', priority: 0 }],
      },
    ],
  },
  { ...replicaUrl('http://replica:8080'), groups: ['smoke'], readiness_path: '/ready' },
);
if (registration.status !== 'current') {
  throw new Error(`Replica registration status: ${registration.status}`);
}

await serve(new HelloVerifier(admin, registration), (_request, response) => {
  response.end('scratch replica');
}, { host: '0.0.0.0', port: 8080 });
