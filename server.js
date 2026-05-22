import dotenv from 'dotenv'
dotenv.config()

import express from 'express'
import cors from 'cors'

const PORT = process.env.PORT || 3002
const FB_VERIFY_TOKEN = process.env.FB_VERIFY_TOKEN || 'livestream_webhook_2026'
const FB_PAGE_TOKEN = process.env.FB_PAGE_TOKEN || ''

// ─── SSE clients ─────────────────────────────────────────────────────────────
const sseClients = new Set()

function broadcast(event, data) {
  const msg = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`
  for (const res of sseClients) {
    try { res.write(msg) } catch { sseClients.delete(res) }
  }
}

// ─── Resolve comment identity via Graph API ─────────────────────────────────
async function resolveCommentIdentity(fbCommentId) {
  if (!fbCommentId || !FB_PAGE_TOKEN) return null
  try {
    const url = `https://graph.facebook.com/v21.0/${fbCommentId}?fields=from{id,name,picture{url}},message,created_time&access_token=${FB_PAGE_TOKEN}`
    const res = await fetch(url)
    if (!res.ok) return null
    const data = await res.json()
    if (!data?.from?.id || !data?.from?.name) return null
    return {
      customerName: data.from.name,
      facebookUserId: data.from.id,
      avatarUrl: data.from.picture?.data?.url || data.from.picture?.url || null,
      commentText: data.message || null,
      createdAt: data.created_time || null,
      fbCommentId,
    }
  } catch (err) {
    console.error(`[resolve] Error for ${fbCommentId}:`, err.message)
    return null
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
app.post('/webhook', async (req, res) => {
  const body = req.body
  console.log(`[webhook] Received: object=${body.object} entries=${(body.entry || []).length}`)

  // Respond immediately to Facebook (they require 200 within 20s)
  res.sendStatus(200)

  // Process in background
  if (body.object !== 'page') return

  for (const entry of (body.entry || [])) {
    for (const change of (entry.changes || [])) {
      if (change.field !== 'feed') continue

      const value = change.value
      if (!value || value.item !== 'comment') continue

      const commentId = value.comment_id
      const parentId = value.parent_id // for replies on live video
      const postId = value.post_id

      console.log(`[webhook] Comment event: comment_id=${commentId} verb=${value.verb}`)

      // Skip removed comments
      if (value.verb === 'remove') continue

      // Try to extract data directly from webhook payload
      let comment = {
        fbCommentId: commentId,
        customerName: value.from?.name || null,
        facebookUserId: value.from?.id || null,
        commentText: value.message || '',
        avatarUrl: null,
        createdAt: value.created_time ? new Date(value.created_time * 1000).toISOString() : new Date().toISOString(),
        platform: 'facebook',
        postId,
        parentId,
      }

      // If webhook didn't include user info, resolve via Graph API
      if (!comment.customerName && FB_PAGE_TOKEN && commentId) {
        const resolved = await resolveCommentIdentity(commentId)
        if (resolved) {
          comment = { ...comment, ...resolved }
        } else {
          comment.customerName = 'Unknown'
        }
      }

      // Get avatar URL via Graph API if we have userId
      if (!comment.avatarUrl && comment.facebookUserId && FB_PAGE_TOKEN) {
        try {
          const picRes = await fetch(`https://graph.facebook.com/v21.0/${comment.facebookUserId}/picture?type=large&redirect=false&access_token=${FB_PAGE_TOKEN}`)
          if (picRes.ok) {
            const picData = await picRes.json()
            comment.avatarUrl = picData.data?.url || null
          }
        } catch {}
      }

      // Broadcast to all connected FE clients
      broadcast('new-comment', comment)
      console.log(`[webhook] Broadcast: ${comment.customerName}: ${comment.commentText}`)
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
  console.log(`[webhook-service] FB_PAGE_TOKEN: ${FB_PAGE_TOKEN ? 'configured' : 'not set'}`)
})
