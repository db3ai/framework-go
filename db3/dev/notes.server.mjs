import { readFile } from 'node:fs/promises';

/** Loads the authored Notes shell and exposes its browser sources to the Vite HTML transform. */
export async function render() {
	const template = await readFile(new URL('../../apps/notes/web/notes.html', import.meta.url), 'utf8');
	return template
		.replace('"/assets/notes.mjs"', '"/apps/notes/web/notes.mjs"')
		.replace('"/auth/recovery.css"', '"/apps/notes/web/auth/recovery.css"');
}
