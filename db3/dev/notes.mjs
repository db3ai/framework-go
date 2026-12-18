import { fileURLToPath } from 'node:url';
import { runNativeDevelopment } from './nativeDevelopment.mjs';

await runNativeDevelopment({
	root: fileURLToPath(new URL('../../', import.meta.url)),
	sourcePaths: ['apps/notes/web'],
	serverEntry: '/db3/dev/notes.server.mjs',
	documentTemplate: '/apps/notes/web/notes.html',
});
