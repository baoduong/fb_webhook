import dotenv from 'dotenv'
dotenv.config()

import express from 'express'
import cors from 'cors'

const PORT = process.env.PORT || 3002
const FB_VERIFY_TOKEN = process.env.FB_VERIFY_TOKEN || 'livestream_webhook_2026'

// ─── SSE clients ─────────────────────────────────────────────────────────────
const sseClients = new Set()

function broadcast(event, data) {
  const msg = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`
  for (const res of sseClients) {
    try { res.write(msg) } catch { sseClients.delete(res) }
  }
}



// ─── Express app ─────────────────────────────────────────────────────────────
const app = express()
app.use(cors())
app.use(express.json())

// ── Health ───────────────────────────────────────────────────────────────────
app.get('/health', (req, res) => res.send('ok'))

// ── SSE stream ───────────────────────────────────────────────────────────────
// FE connects here to receive real-time comments from Facebook webhook
app.get('/api/stream', (req, res) => {
  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache',
    'Connection': 'keep-alive',
    'Access-Control-Allow-Origin': '*',
  })
  res.write('\n')

  // Send init event (no state — stateless service)
  res.write(`event: init\ndata: ${JSON.stringify({ connected: true })}\n\n`)

  sseClients.add(res)
  console.log(`[sse] Connected (${sseClients.size})`)

  // Keep-alive ping every 30s to prevent connection timeout on Vercel
  const keepAlive = setInterval(() => {
    try { res.write(`:ping\n\n`) } catch { clearInterval(keepAlive) }
  }, 30000)

  req.on('close', () => {
    clearInterval(keepAlive)
    sseClients.delete(res)
    console.log(`[sse] Disconnected (${sseClients.size})`)
  })
})

// ── Facebook Webhook Verification ────────────────────────────────────────────
app.get('/webhook', (req, res) => {
  const mode = req.query['hub.mode']
  const token = req.query['hub.verify_token']
  const challenge = req.query['hub.challenge']
  console.log(`[webhook] Verification: mode=${mode} token=${token}`)
  if (mode === 'subscribe' && token === FB_VERIFY_TOKEN) {
    console.log('[webhook] Verified!')
    return res.status(200).send(challenge)
  }
  res.sendStatus(403)
})

// ── Facebook Webhook Event Receiver ──────────────────────────────────────────
// Hybrid mode: webhook triggers enricher on printer-service to resolve user info
// Webhook payload may NOT have from.name/from.id (needs pages_read_engagement approval)
// So we just relay the raw signal + whatever data we have
app.post('/webhook', (req, res) => {
  const body = req.body
  console.log(`[webhook] Received: object=${body.object} entries=${(body.entry || []).length}`)

  // Respond immediately to Facebook (they require 200 within 20s)
  res.sendStatus(200)

  if (body.object !== 'page') return

  for (const entry of (body.entry || [])) {
    for (const change of (entry.changes || [])) {
      if (change.field !== 'feed') continue

      const value = change.value
      if (!value || value.item !== 'comment') continue

      const commentId = value.comment_id
      const postId = value.post_id

      console.log(`[webhook] Comment event: comment_id=${commentId} verb=${value.verb}`)

      // Skip removed comments
      if (value.verb === 'remove') {
        broadcast('comment-removed', { fbCommentId: commentId })
        continue
      }

      // Broadcast raw webhook data — printer-service enricher will resolve identity
      const comment = {
        fbCommentId: commentId,
        customerName: value.from?.name || null,
        facebookUserId: value.from?.id || null,
        commentText: value.message || '',
        createdAt: value.created_time ? new Date(value.created_time * 1000).toISOString() : new Date().toISOString(),
        platform: 'facebook',
        postId,
        verb: value.verb,
      }

      broadcast('new-comment', comment)
      console.log(`[webhook] Broadcast: comment_id=${commentId} name=${comment.customerName || '(pending enrichment)'} text=${comment.commentText}`)
    }
  }
})

// ── Privacy Policy ───────────────────────────────────────────────────────────
import { readFileSync } from 'fs'
import { fileURLToPath } from 'url'
import path from 'path'

const __dirname = path.dirname(fileURLToPath(import.meta.url))

app.get('/privacy', (req, res) => {
  const html = readFileSync(path.join(__dirname, 'privacy.html'), 'utf-8')
  res.type('html').send(html)
})

// ── Start server ─────────────────────────────────────────────────────────────
app.listen(PORT, () => {
  console.log(`[webhook-service] Running on http://localhost:${PORT}`)
  console.log(`[webhook-service] SSE: /api/stream`)
  console.log(`[webhook-service] Webhook: /webhook`)
  console.log(`[webhook-service] FB_PAGE_TOKEN: not needed (hybrid mode, enricher resolves identity)`)
})
