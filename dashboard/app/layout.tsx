import type { Metadata } from 'next'
import './globals.css'

export const metadata: Metadata = {
  title: 'StadiumPulse',
  description: 'Real-time stadium operations intelligence',
}

export default function RootLayout({
  children,
}: {
  children: React.ReactNode
}) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  )
}