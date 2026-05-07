'use client'

import { useEffect, useState, useRef } from 'react'
import * as d3 from 'd3'

// --- TYPES ---
interface Section {
  section: number
  density_pct: number
  current_count: number
  capacity: number
  timestamp: string | null
}

interface Stand {
  stand_id: string
  total_sales: number
  last_item: string | null
  last_timestamp: string | null
}

interface Pipeline {
  last_event: string | null
  events_processed: string | null
  dlq_count: string | number
}

interface WebSocketPayload {
  timestamp: string
  sections: Section[]
  stands: Stand[]
  pipeline: Pipeline
}

// --- COLORS ---
function getSectionFill(density: number): string {
  if (density >= 75) return '#FEE2E2'
  if (density >= 50) return '#FEF3C7'
  return '#DCFCE7'
}

function getSectionStroke(density: number): string {
  if (density >= 75) return '#EF4444'
  if (density >= 50) return '#F59E0B'
  return '#22C55E'
}

function getSectionText(density: number): string {
  if (density >= 75) return '#991B1B'
  if (density >= 50) return '#92400E'
  return '#166534'
}

function getStatusLabel(density: number): string {
  if (density >= 75) return 'High'
  if (density >= 50) return 'Medium'
  return 'Low'
}

function getStatusColor(density: number): string {
  if (density >= 75) return '#EF4444'
  if (density >= 50) return '#F59E0B'
  return '#22C55E'
}

export default function Dashboard() {
  const [sections, setSections] = useState<Section[]>([])
  const [stands, setStands] = useState<Stand[]>([])
  const [pipeline, setPipeline] = useState<Pipeline | null>(null)
  const [selectedSection, setSelectedSection] = useState<Section | null>(null)
  const [connected, setConnected] = useState(false)
  const [lastUpdate, setLastUpdate] = useState<string>('')
  const svgRef = useRef<SVGSVGElement>(null)
  const wsRef = useRef<WebSocket | null>(null)

  // --- WEBSOCKET ---
  useEffect(() => {
    function connect() {
      const ws = new WebSocket('ws://localhost:8000/ws')
      wsRef.current = ws

      ws.onopen = () => {
        setConnected(true)
      }

      ws.onmessage = (event) => {
        const data: WebSocketPayload = JSON.parse(event.data)
        setSections(data.sections)
        setStands(data.stands)
        setPipeline(data.pipeline)
        setLastUpdate(new Date().toLocaleTimeString())
      }

      ws.onclose = () => {
        setConnected(false)
        setTimeout(connect, 3000)
      }

      ws.onerror = () => {
        ws.close()
      }
    }

    connect()
    return () => { wsRef.current?.close() }
  }, [])

  // --- D3 MAP ---
  useEffect(() => {
    if (!svgRef.current || sections.length === 0) return

    const svg = d3.select(svgRef.current)
    svg.selectAll('*').remove()

    const cols = 8
    const cellW = 62
    const cellH = 42
    const gap = 5
    const offsetX = 52
    const offsetY = 16

    const rowLabels = ['Upper C', 'Upper B', 'Upper A', 'Lower C', 'Lower B', 'Lower A']

    rowLabels.forEach((label, rowIndex) => {
      const actualRow = rowIndex < 3 ? rowIndex : rowIndex + 1
      svg.append('text')
        .attr('x', offsetX - 10)
        .attr('y', offsetY + actualRow * (cellH + gap) + cellH / 2)
        .attr('text-anchor', 'end')
        .attr('dominant-baseline', 'central')
        .attr('fill', '#6B7280')
        .attr('font-size', '10px')
        .text(label.split(' ')[1])
    })

    svg.append('rect')
      .attr('x', offsetX)
      .attr('y', offsetY + 3 * (cellH + gap))
      .attr('width', cols * (cellW + gap) - gap)
      .attr('height', cellH / 2)
      .attr('fill', '#EFF6FF')
      .attr('stroke', '#BFDBFE')
      .attr('stroke-width', 1)
      .attr('rx', 6)

    svg.append('text')
      .attr('x', offsetX + (cols * (cellW + gap)) / 2)
      .attr('y', offsetY + 3 * (cellH + gap) + cellH / 4)
      .attr('text-anchor', 'middle')
      .attr('dominant-baseline', 'central')
      .attr('fill', '#3B82F6')
      .attr('font-size', '10px')
      .attr('font-weight', '500')
      .text('Court')

    sections.forEach((section, i) => {
      const row = Math.floor(i / cols)
      const col = i % cols
      const actualRow = row < 3 ? row : row + 1
      const x = offsetX + col * (cellW + gap)
      const y = offsetY + actualRow * (cellH + gap)

      const isSelected = selectedSection?.section === section.section

      const g = svg.append('g')
        .attr('cursor', 'pointer')
        .on('click', () => setSelectedSection(section))

      g.append('rect')
        .attr('x', x)
        .attr('y', y)
        .attr('width', cellW)
        .attr('height', cellH)
        .attr('rx', 6)
        .attr('fill', getSectionFill(section.density_pct))
        .attr('stroke', isSelected ? '#1D4ED8' : getSectionStroke(section.density_pct))
        .attr('stroke-width', isSelected ? 2.5 : 1)

      g.append('text')
        .attr('x', x + cellW / 2)
        .attr('y', y + cellH / 2 - 5)
        .attr('text-anchor', 'middle')
        .attr('dominant-baseline', 'central')
        .attr('fill', getSectionText(section.density_pct))
        .attr('font-size', '10px')
        .attr('font-weight', '600')
        .text(section.section)

      g.append('text')
        .attr('x', x + cellW / 2)
        .attr('y', y + cellH / 2 + 8)
        .attr('text-anchor', 'middle')
        .attr('dominant-baseline', 'central')
        .attr('fill', getSectionText(section.density_pct))
        .attr('font-size', '9px')
        .text(`${section.density_pct.toFixed(0)}%`)
    })

  }, [sections, selectedSection])

  const totalFans = sections.reduce((a, s) => a + s.current_count, 0)
  const redSections = sections.filter(s => s.density_pct >= 75).length
  const yellowSections = sections.filter(s => s.density_pct >= 50 && s.density_pct < 75).length

  return (
    <div style={{
      minHeight: '100vh',
      backgroundColor: '#F9FAFB',
      padding: '16px',
      fontFamily: '-apple-system, BlinkMacSystemFont, Segoe UI, sans-serif'
    }}>

      {/* TOP BAR */}
      <div style={{
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'space-between',
        marginBottom: '16px',
        padding: '12px 20px',
        backgroundColor: '#FFFFFF',
        borderRadius: '10px',
        border: '1px solid #E5E7EB',
        boxShadow: '0 1px 3px rgba(0,0,0,0.05)'
      }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: '12px' }}>
          <span style={{ fontSize: '16px', fontWeight: '600', color: '#111827' }}>
            StadiumPulse
          </span>
          <span style={{
            fontSize: '11px',
            backgroundColor: '#EFF6FF',
            color: '#1D4ED8',
            padding: '3px 10px',
            borderRadius: '20px',
            fontWeight: '500'
          }}>
            Lakers vs Celtics — Q3
          </span>
        </div>
        <div style={{ display: 'flex', alignItems: 'center', gap: '16px' }}>
          <span style={{ fontSize: '12px', color: '#9CA3AF' }}>
            Updated {lastUpdate || '--'}
          </span>
          <div style={{ display: 'flex', alignItems: 'center', gap: '5px' }}>
            <div style={{
              width: '7px',
              height: '7px',
              borderRadius: '50%',
              backgroundColor: connected ? '#22C55E' : '#EF4444',
              animation: connected ? 'pulse 1.5s infinite' : 'none'
            }} />
            <span style={{
              fontSize: '12px',
              fontWeight: '500',
              color: connected ? '#16A34A' : '#DC2626'
            }}>
              {connected ? 'Live' : 'Disconnected'}
            </span>
          </div>
        </div>
      </div>

      {/* METRIC CARDS */}
      <div style={{
        display: 'grid',
        gridTemplateColumns: 'repeat(4, 1fr)',
        gap: '12px',
        marginBottom: '16px'
      }}>
        {[
          {
            label: 'Total fans',
            value: totalFans.toLocaleString(),
            sub: 'in venue now',
            accent: '#3B82F6'
          },
          {
            label: 'Events processed',
            value: pipeline?.events_processed || '0',
            sub: 'by pipeline',
            accent: '#8B5CF6'
          },
          {
            label: 'High density',
            value: String(redSections),
            sub: 'sections over 75%',
            accent: '#EF4444'
          },
          {
            label: 'Medium density',
            value: String(yellowSections),
            sub: 'sections 50–75%',
            accent: '#F59E0B'
          },
        ].map((card) => (
          <div key={card.label} style={{
            backgroundColor: '#FFFFFF',
            border: '1px solid #E5E7EB',
            borderRadius: '10px',
            padding: '16px',
            borderTop: `3px solid ${card.accent}`,
            boxShadow: '0 1px 3px rgba(0,0,0,0.04)'
          }}>
            <div style={{ fontSize: '11px', color: '#6B7280', marginBottom: '6px', fontWeight: '500' }}>
              {card.label.toUpperCase()}
            </div>
            <div style={{ fontSize: '24px', fontWeight: '700', color: '#111827' }}>
              {card.value}
            </div>
            <div style={{ fontSize: '11px', color: '#9CA3AF', marginTop: '3px' }}>
              {card.sub}
            </div>
          </div>
        ))}
      </div>

      {/* MAIN GRID */}
      <div style={{ display: 'grid', gridTemplateColumns: '1fr 300px', gap: '12px' }}>

        {/* LEFT — MAP */}
        <div style={{
          backgroundColor: '#FFFFFF',
          border: '1px solid #E5E7EB',
          borderRadius: '10px',
          padding: '16px',
          boxShadow: '0 1px 3px rgba(0,0,0,0.04)'
        }}>
          <div style={{
            display: 'flex',
            justifyContent: 'space-between',
            alignItems: 'center',
            marginBottom: '14px'
          }}>
            <span style={{ fontSize: '13px', fontWeight: '600', color: '#374151' }}>
              Live seating map
            </span>
            <div style={{ display: 'flex', gap: '14px' }}>
              {[
                { color: '#22C55E', fill: '#DCFCE7', label: 'Low' },
                { color: '#F59E0B', fill: '#FEF3C7', label: 'Medium' },
                { color: '#EF4444', fill: '#FEE2E2', label: 'High' },
              ].map(l => (
                <div key={l.label} style={{ display: 'flex', alignItems: 'center', gap: '5px' }}>
                  <div style={{
                    width: '12px',
                    height: '12px',
                    backgroundColor: l.fill,
                    border: `1.5px solid ${l.color}`,
                    borderRadius: '3px'
                  }} />
                  <span style={{ fontSize: '11px', color: '#6B7280' }}>{l.label}</span>
                </div>
              ))}
            </div>
          </div>
          <svg ref={svgRef} width="100%" viewBox="0 0 620 360" />
          <div style={{ fontSize: '11px', color: '#9CA3AF', marginTop: '8px' }}>
            Click any section for details · Updates every 10 seconds via WebSocket
          </div>
        </div>

        {/* RIGHT PANEL */}
        <div style={{ display: 'flex', flexDirection: 'column', gap: '12px' }}>

          {/* SECTION DETAIL */}
          <div style={{
            backgroundColor: '#FFFFFF',
            border: '1px solid #E5E7EB',
            borderRadius: '10px',
            padding: '14px',
            boxShadow: '0 1px 3px rgba(0,0,0,0.04)'
          }}>
            <div style={{
              fontSize: '11px',
              fontWeight: '600',
              color: '#6B7280',
              textTransform: 'uppercase',
              letterSpacing: '0.05em',
              marginBottom: '10px'
            }}>
              Section detail
            </div>
            {selectedSection ? (
              <div>
                {[
                  { k: 'Section', v: String(selectedSection.section) },
                  { k: 'Density', v: `${selectedSection.density_pct.toFixed(1)}%` },
                  { k: 'Occupancy', v: `${selectedSection.current_count} / ${selectedSection.capacity}` },
                  { k: 'Status', v: getStatusLabel(selectedSection.density_pct), color: getStatusColor(selectedSection.density_pct) },
                ].map(row => (
                  <div key={row.k} style={{
                    display: 'flex',
                    justifyContent: 'space-between',
                    alignItems: 'center',
                    padding: '7px 0',
                    borderBottom: '1px solid #F3F4F6',
                    fontSize: '13px'
                  }}>
                    <span style={{ color: '#6B7280' }}>{row.k}</span>
                    <span style={{
                      fontWeight: '600',
                      color: row.color || '#111827'
                    }}>{row.v}</span>
                  </div>
                ))}
              </div>
            ) : (
              <div style={{
                fontSize: '12px',
                color: '#9CA3AF',
                textAlign: 'center',
                padding: '24px 0'
              }}>
                Click a section on the map
              </div>
            )}
          </div>

          {/* STAND SALES */}
          <div style={{
            backgroundColor: '#FFFFFF',
            border: '1px solid #E5E7EB',
            borderRadius: '10px',
            padding: '14px',
            boxShadow: '0 1px 3px rgba(0,0,0,0.04)'
          }}>
            <div style={{
              fontSize: '11px',
              fontWeight: '600',
              color: '#6B7280',
              textTransform: 'uppercase',
              letterSpacing: '0.05em',
              marginBottom: '12px'
            }}>
              Stand sales
            </div>
            <div style={{ display: 'flex', flexDirection: 'column', gap: '10px' }}>
              {stands.map(stand => (
                <div key={stand.stand_id}>
                  <div style={{
                    display: 'flex',
                    justifyContent: 'space-between',
                    marginBottom: '4px',
                    fontSize: '12px'
                  }}>
                    <span style={{ color: '#374151', fontWeight: '500' }}>
                      Stand {stand.stand_id}
                    </span>
                    <span style={{ color: '#111827', fontWeight: '600' }}>
                      ${stand.total_sales.toFixed(0)}
                    </span>
                  </div>
                  <div style={{
                    height: '6px',
                    backgroundColor: '#F3F4F6',
                    borderRadius: '3px',
                    overflow: 'hidden'
                  }}>
                    <div style={{
                      height: '100%',
                      width: `${Math.min((stand.total_sales / 3000) * 100, 100)}%`,
                      backgroundColor: stand.total_sales > 2000 ? '#22C55E' : '#3B82F6',
                      borderRadius: '3px',
                      transition: 'width 1s ease'
                    }} />
                  </div>
                </div>
              ))}
            </div>
          </div>

          {/* PIPELINE HEALTH */}
          <div style={{
            backgroundColor: '#FFFFFF',
            border: '1px solid #E5E7EB',
            borderRadius: '10px',
            padding: '14px',
            boxShadow: '0 1px 3px rgba(0,0,0,0.04)'
          }}>
            <div style={{
              fontSize: '11px',
              fontWeight: '600',
              color: '#6B7280',
              textTransform: 'uppercase',
              letterSpacing: '0.05em',
              marginBottom: '10px'
            }}>
              Pipeline health
            </div>
            <div>
              {[
                {
                  k: 'Last event',
                  v: pipeline?.last_event
                    ? new Date(pipeline.last_event).toLocaleTimeString()
                    : 'waiting...'
                },
                { k: 'Processed', v: pipeline?.events_processed || '0' },
                { k: 'Failed (DLQ)', v: String(pipeline?.dlq_count || 0) },
              ].map(row => (
                <div key={row.k} style={{
                  display: 'flex',
                  justifyContent: 'space-between',
                  alignItems: 'center',
                  padding: '7px 0',
                  borderBottom: '1px solid #F3F4F6',
                  fontSize: '13px'
                }}>
                  <span style={{ color: '#6B7280' }}>{row.k}</span>
                  <span style={{ fontWeight: '600', color: '#111827' }}>{row.v}</span>
                </div>
              ))}
            </div>
          </div>

        </div>
      </div>
    </div>
  )
}