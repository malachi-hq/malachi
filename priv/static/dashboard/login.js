'use strict';

// The login page's script, served as /login.js so the Content-Security-Policy can say script-src 'self' with
// no 'unsafe-inline'. It is public: the page that loads it has no session yet.

// An error is an application/problem+json body whose type is a translation key; anything else gets the
// generic message.
function getErrorMessage(type) {
  const messages = {
    'errors.auth.invalid_credentials': 'Invalid username or password',
    'errors.http.rate_limited': 'Too many attempts. Please try again later.',
    'errors.http.invalid_request': 'Enter a username and a password.',
    'errors.http.header_fields_too_large': 'The request was too large. Clear the cookies for this site and try again.',
    'errors.auth.csrf_rejected':
      'This login page expired. Reload it and try again. If it keeps happening, the dashboard is set for HTTPS ' +
      'and was reached over plain HTTP.',
    'errors.http.unsupported_media_type': 'The browser sent the login in a form the dashboard does not take. Reload the page.'
  };
  return Object.prototype.hasOwnProperty.call(messages, type) ? messages[type] : 'An error occurred. Please try again.';
}

// The fetch options of one login: JSON, which a form on another site cannot send without a preflight, with
// the page's token, which another site cannot read (Malachi.Dashboard.LoginGuard).
function buildLoginRequest(username, password, csrfToken) {
  return {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ username, password, csrf_token: csrfToken })
  };
}

// The token of a freshly loaded login page, or null. Each load of /login sets a new token and its cookie, so a
// page loaded earlier (another tab) holds a token the cookie no longer matches.
function csrfTokenFromPage(html) {
  const match = /name="csrf_token" value="([A-Za-z0-9_-]+)"/.exec(html);
  return match ? match[1] : null;
}

// One login, with `fetchFn` for fetch. Refused for its token alone, it loads the login page again, which sets a
// fresh token and cookie, and tries once more with that token: every load of the page still has a token of its
// own, and another site still can neither send the JSON nor read the page. Answers { ok, type, token }, the
// token being the one that was last sent.
async function submitLogin(fetchFn, username, password, csrfToken) {
  const attempt = async token => {
    const response = await fetchFn('/login', buildLoginRequest(username, password, token));
    const data = await response.json();
    return { ok: response.ok && data.s === 'ok', type: data.type, token };
  };

  const first = await attempt(csrfToken);
  if (first.ok || first.type !== 'errors.auth.csrf_rejected') return first;

  const page = await fetchFn('/login', { method: 'GET', credentials: 'same-origin' });
  const fresh = page.ok ? csrfTokenFromPage(await page.text()) : null;
  return fresh ? attempt(fresh) : first;
}

function startLogin() {
  const form = document.getElementById('loginForm');
  const errorDiv = document.getElementById('error');
  const loginBtn = document.getElementById('loginBtn');

  form.addEventListener('submit', async e => {
    e.preventDefault();

    const username = document.getElementById('username').value;
    const password = document.getElementById('password').value;
    const csrfField = document.getElementById('csrfToken');

    errorDiv.classList.remove('show');
    loginBtn.disabled = true;
    loginBtn.textContent = 'Logging in...';

    try {
      const result = await submitLogin(fetch, username, password, csrfField.value);
      // the form keeps the token the cookie now matches, for a next try
      csrfField.value = result.token;

      if (result.ok) {
        // The cookie is set by the server (HttpOnly); go to the dashboard.
        window.location.href = '/';
      } else {
        throw new Error(result.type || 'Login failed');
      }
    } catch (error) {
      errorDiv.textContent = getErrorMessage(error.message);
      errorDiv.classList.add('show');
      loginBtn.disabled = false;
      loginBtn.textContent = 'Login';
    }
  });
}

if (typeof document !== 'undefined') {
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', startLogin);
  } else {
    startLogin();
  }
}

if (typeof module !== 'undefined' && module.exports) {
  module.exports = { getErrorMessage, buildLoginRequest, csrfTokenFromPage, submitLogin };
}
