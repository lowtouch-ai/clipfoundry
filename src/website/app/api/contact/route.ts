import { NextRequest, NextResponse } from 'next/server'
import nodemailer from 'nodemailer'

const MAX_FIELD_LENGTH = 2000

// shortcut: one limit shared by all visitors, reset on restart; move to per-visitor limits at the proxy if real users hit it
const SEND_WINDOW_MS = 10 * 60 * 1000
const MAX_SENDS_PER_WINDOW = 20
let recentSends: number[] = []

export async function POST(req: NextRequest) {
  const body = await req.json().catch(() => null)
  if (!body || typeof body !== 'object') {
    return NextResponse.json({ error: 'Invalid request.' }, { status: 400 })
  }
  const { name, email, company, usecase, notes } = body

  if (!name || !email) {
    return NextResponse.json({ error: 'Name and email are required.' }, { status: 400 })
  }

  const emailOk = /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(String(email))
  if (!emailOk) return NextResponse.json({ error: 'Invalid email address.' }, { status: 400 })

  if ([name, email, company, usecase, notes].some((v) => String(v ?? '').length > MAX_FIELD_LENGTH)) {
    return NextResponse.json({ error: `Please keep each field under ${MAX_FIELD_LENGTH} characters.` }, { status: 400 })
  }

  if (!process.env.SMTP_HOST || !process.env.SMTP_USER || !process.env.SMTP_PASS || !process.env.MAIL_TO) {
    console.error('Mail service not configured: missing SMTP_HOST, SMTP_USER, SMTP_PASS, or MAIL_TO')
    return NextResponse.json({ error: 'Service temporarily unavailable. Please try again later.' }, { status: 503 })
  }

  const now = Date.now()
  recentSends = recentSends.filter((t) => now - t < SEND_WINDOW_MS)
  if (recentSends.length >= MAX_SENDS_PER_WINDOW) {
    console.error('Contact form send limit reached')
    return NextResponse.json({ error: 'Too many requests. Please try again later.' }, { status: 429 })
  }
  recentSends.push(now)

  const port = Number(process.env.SMTP_PORT) || 587
  const transporter = nodemailer.createTransport({
    host: process.env.SMTP_HOST,
    port,
    secure: port === 465,
    requireTLS: port !== 465,
    auth: {
      user: process.env.SMTP_USER,
      pass: process.env.SMTP_PASS,
    },
  })

  try {
    await transporter.sendMail({
      from: `"ClipFoundry Early Access" <${process.env.FROMMAIL || process.env.SMTP_USER}>`,
      to: process.env.MAIL_TO,
      subject: `ClipFoundry Early Access Request — ${name}`,
      text:
        `Name:      ${name}\n` +
        `Email:     ${email}\n` +
        `Company:   ${company || '—'}\n` +
        `Use case:  ${usecase}\n` +
        `Notes:     ${notes || '—'}`,
    })
    return NextResponse.json({ success: true })
  } catch (err) {
    console.error('sendMail failed:', err)
    return NextResponse.json({ error: 'Failed to send. Please try again later.' }, { status: 500 })
  }
}
