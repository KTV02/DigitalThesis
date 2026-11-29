import assert from 'node:assert/strict';
import test from 'node:test';
import { preview } from 'vite';

test('the production build serves its HTML, JavaScript, and stylesheet', async (context) => {
  const server = await preview({ preview: { host: '127.0.0.1', port: 0 } });
  context.after(() => new Promise((resolve, reject) => {
    server.httpServer.close((error) => error ? reject(error) : resolve());
  }));

  const [baseUrl] = server.resolvedUrls.local;
  const page = await fetch(baseUrl);
  assert.equal(page.status, 200);
  const html = await page.text();
  assert.match(html, /<div id="root"><\/div>/);

  const assets = [
    [/<script\b[^>]*\bsrc="([^"]+\.js)"/, /(?:java|ecma)script/],
    [/<link\b[^>]*\bhref="([^"]+\.css)"/, /text\/css/],
  ];
  for (const [urlPattern, contentType] of assets) {
    const assetPath = html.match(urlPattern)?.[1];
    assert.ok(assetPath, `Missing asset matching ${urlPattern}`);
    const asset = await fetch(new URL(assetPath, baseUrl));
    assert.equal(asset.status, 200, assetPath);
    assert.match(asset.headers.get('content-type'), contentType, assetPath);
    assert.ok((await asset.text()).trim().length, `${assetPath} is empty`);
  }
});
