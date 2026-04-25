const http = require('http');
const https = require('https');
const { pipeline } = require('stream');

// Ã¢â€â‚¬Ã¢â€â‚¬ Your foreign VPS details Ã¢â€â‚¬Ã¢â€â‚¬
const VPS_HOST = process.env.VPS_HOST || '185.181.208.92';
const VPS_PORT = parseInt(process.env.VPS_PORT || '8443', 10);
const VPS_HTTPS = (process.env.VPS_HTTPS || 'false') === 'true';

const HTTP_AGENT = new http.Agent({ keepAlive: true, maxSockets: 100 });
const HTTPS_AGENT = new https.Agent({ keepAlive: true, maxSockets: 100 });

const SKIP_REQ_HEADERS = new Set([
  'host', 'x-forwarded-for', 'x-forwarded-host', 'x-forwarded-proto',
  'x-vercel-id', 'x-real-ip', 'x-vercel-deployment-url',
  'x-vercel-forwarded-for', 'connection',
]);

const SKIP_RES_HEADERS = new Set(['connection', 'keep-alive', 'transfer-encoding']);

module.exports = async (req, res) => {
  const transport = VPS_HTTPS ? https : http;
  const agent = VPS_HTTPS ? HTTPS_AGENT : HTTP_AGENT;

  const fwdHeaders = {};
  for (const [k, v] of Object.entries(req.headers)) {
    if (!SKIP_REQ_HEADERS.has(k.toLowerCase())) {
      fwdHeaders[k] = v;
    }
  }
  fwdHeaders.host = `${VPS_HOST}:${VPS_PORT}`;

  return new Promise((resolve) => {
    let settled = false;
    function done() {
      if (settled) return;
      settled = true;
      resolve();
    }

    const proxyReq = transport.request({
      hostname: VPS_HOST,
      port: VPS_PORT,
      path: req.url,
      method: req.method,
      headers: fwdHeaders,
      timeout: 28000,
      agent,
    }, (proxyRes) => {
      const respHeaders = {};
      for (const [k, v] of Object.entries(proxyRes.headers)) {
        if (!SKIP_RES_HEADERS.has(k.toLowerCase())) {
          respHeaders[k] = v;
        }
      }
      respHeaders['cache-control'] = 'no-store';

      res.writeHead(proxyRes.statusCode, respHeaders);

      pipeline(proxyRes, res, (err) => {
        if (err && !res.writableEnded) {
          try {
            res.destroy(err);
          } catch (_) {
            /* ignore */
          }
        }
        done();
      });
    });

    function failClient(status, body) {
      if (settled) return;
      if (!res.headersSent) {
        res.writeHead(status);
        res.end(body);
      } else if (!res.writableEnded) {
        try {
          res.destroy();
        } catch (_) {
          /* ignore */
        }
      }
      done();
    }

    /** Connection / TLS / early-close errors can surface on proxyReq and on pipeline(req, proxyReq). */
    function upstreamOrUploadError(err) {
      if (settled) return;
      req.destroy();
      const aborted = req.aborted || err?.code === 'ERR_STREAM_PREMATURE_CLOSE';
      if (aborted) {
        if (!res.writableEnded) {
          try {
            res.destroy();
          } catch (_) {
            /* ignore */
          }
        }
        done();
        return;
      }
      const msg = err && err.message ? err.message : String(err);
      failClient(502, 'VPS error: ' + msg);
    }

    req.on('aborted', () => {
      proxyReq.destroy();
    });

    req.on('error', () => {
      proxyReq.destroy();
    });

    proxyReq.on('error', upstreamOrUploadError);

    proxyReq.on('timeout', () => {
      proxyReq.destroy();
      failClient(504, 'Timeout');
    });

    pipeline(req, proxyReq, (err) => {
      if (err) {
        proxyReq.destroy();
        upstreamOrUploadError(err);
      }
    });
  });
};
