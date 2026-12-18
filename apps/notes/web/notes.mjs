import { signInWithPasskey, supportsPasskeys } from './auth/passkeys.mjs';

const auth = document.querySelector('#auth');
const account = document.querySelector('#account');
const notebook = document.querySelector('#notebook');
const error = document.querySelector('#error');
let recoveryEnabled = false;
let passkeyEnabled = false;
let challenge = '';

/**
 * Calls an app-owned JSON endpoint through the browser's same-origin session.
 * @param {string} path - The Notes API path.
 * @param {Record<string, string>} [body] - Fields for a form submission.
 */
async function api(path, body) {
	const response = await fetch('/api' + path, {
		method: body ? 'POST' : 'GET',
		headers: body ? { 'Content-Type': 'application/json' } : {},
		body: body ? JSON.stringify(body) : undefined,
	});
	const data = await response.json();
	if (!response.ok) throw new Error(data.message || 'Notes could not complete the request.');
	return data;
}

/** Switches account modes and disables fields irrelevant to the selected action. */
function showAccount() {
	const registering = !challenge && location.hash === '#register';
	const heading = challenge ? 'Verify your sign-in' : registering ? 'Create an account' : 'Sign in';
	document.querySelector('#account-heading').textContent = heading;
	document.querySelector('#account-submit').textContent = heading;
	document.querySelector('#name-field').hidden = !registering;
	document.querySelector('#credentials').hidden = Boolean(challenge);
	document.querySelector('#factor-field').hidden = !challenge;
	account.elements.name.required = registering;
	account.elements.email.disabled = Boolean(challenge);
	account.elements.password.disabled = Boolean(challenge);
	account.elements.password.autocomplete = registering ? 'new-password' : 'current-password';
	account.elements.code.required = Boolean(challenge);
	const mode = document.querySelector('#account-mode');
	mode.textContent = challenge ? 'Use password again' : registering ? 'Sign in instead' : 'Create an account';
	mode.href = registering || challenge ? '#login' : '#register';
	document.querySelector('#recover').hidden = !recoveryEnabled || Boolean(challenge) || registering;
	document.querySelector('#passkey-login').hidden = !passkeyEnabled || !supportsPasskeys() || Boolean(challenge) || registering;
}

/** Renders owned notes as text and refreshes the visible session projection. */
async function refresh() {
	const { user } = await api('/me');
	auth.hidden = Boolean(user);
	notebook.hidden = !user;
	if (!user) {
		document.querySelector('#notes').replaceChildren();
		showAccount();
		return;
	}
	document.querySelector('#identity').textContent = user.name;
	const { notes } = await api('/notes');
	const cards = notes.map(note => {
		const section = document.createElement('article');
		const title = document.createElement('h2');
		const body = document.createElement('p');
		const assistant = document.createElement('a');
		title.textContent = note.title;
		body.textContent = note.body;
		assistant.textContent = 'Ask about this note';
		assistant.href = '/notes/assistant.html?note=' + encodeURIComponent(note.id);
		section.append(title, body, assistant);
		return section;
	});
	document.querySelector('#notes').replaceChildren(...cards);
}

/** Runs one UI action and reports only its public failure message. */
async function perform(operation) {
	error.textContent = '';
	try { await operation(); } catch (cause) { error.textContent = cause.message || 'Notes is unavailable.'; }
}

/** Registers, signs in, or exchanges a pending authenticator challenge for a session. */
async function signIn(event) {
	event.preventDefault();
	const fieldset = account.querySelector('fieldset');
	if (fieldset.disabled) return;
	const { name, email, password, code } = Object.fromEntries(new FormData(account));
	const registering = location.hash === '#register' && !challenge;
	fieldset.disabled = true;
	await perform(async () => {
		const result = challenge ? await api('/login/two-factor', { challenge, code })
			: registering ? await api('/register', { name, email, password })
			: await api('/login', { email, password });
		challenge = result.twoFactor || '';
		if (challenge) {
			showAccount();
			return;
		}
		await refresh();
	});
	account.elements.password.value = '';
	account.elements.code.value = '';
	fieldset.disabled = false;
	if (challenge) account.elements.code.focus();
}

/** Uses the browser's passkey prompt and reloads Notes after the session is issued. */
async function authenticateWithPasskey() {
	const fieldset = account.querySelector('fieldset');
	if (fieldset.disabled) return;
	fieldset.disabled = true;
	account.elements.password.value = '';
	try {
		await perform(async () => {
			await signInWithPasskey();
			await refresh();
		});
	} finally {
		fieldset.disabled = false;
	}
}

/** Creates a Notes record owned by the verified session. */
async function saveNote(event) {
	event.preventDefault();
	const form = event.currentTarget;
	const button = form.querySelector('button');
	if (button.disabled) return;
	button.disabled = true;
	await perform(async () => {
		await api('/notes', Object.fromEntries(new FormData(form)));
		form.reset();
		await refresh();
	});
	button.disabled = false;
}

/** Revokes the ordinary Notes session before returning to the account form. */
async function logout() {
	await perform(async () => {
		await api('/logout', {});
		account.reset();
		history.replaceState(null, '', '#login');
		await refresh();
	});
}

/** Returns to credential entry when the account navigation link is activated. */
function changeAccountMode() {
	challenge = '';
	account.elements.code.value = '';
	account.elements.password.value = '';
	error.textContent = '';
	queueMicrotask(showAccount);
}

account.addEventListener('submit', signIn);
document.querySelector('#passkey-login').addEventListener('click', authenticateWithPasskey);
document.querySelector('#account-mode').addEventListener('click', changeAccountMode);
window.addEventListener('hashchange', showAccount);
document.querySelector('#new-note').addEventListener('submit', saveNote);
document.querySelector('#logout').addEventListener('click', logout);
void perform(async () => {
	const config = await api('/config');
	recoveryEnabled = config.passwordRecoveryEnabled === true;
	passkeyEnabled = config.passkeyEnabled === true;
	document.querySelector('#passkey-settings').hidden = !passkeyEnabled;
	document.querySelector('#merge-accounts').hidden = config.accountMergeEnabled !== true;
	document.querySelector('#device-notifications').hidden = config.webPushEnabled !== true;
	await refresh();
});
