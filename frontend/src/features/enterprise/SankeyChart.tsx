import { ResponsiveSankey } from '@nivo/sankey'
import type { YearData } from '../../api/belregApi'

interface SankeyChartProps {
  yearData: YearData | null
}

function formatValue(v: number | null | undefined): string {
  if (v == null) return 'N/A'
  return new Intl.NumberFormat('fr-BE', { style: 'currency', currency: 'EUR', maximumFractionDigits: 0 }).format(v)
}

export function SankeyChart({ yearData }: SankeyChartProps) {
  if (!yearData) {
    return <p className="muted">Aucune donnée financière disponible.</p>
  }

  const ca = yearData.ca ?? 0
  const margeBrute = yearData.marge_brute ?? 0
  const resultatNet = yearData.resultat_net ?? 0

  const data = {
    nodes: [
      { id: 'CA', nodeColor: '#4e79a7' },
      { id: 'Marge brute', nodeColor: '#59a14f' },
      { id: 'Résultat net', nodeColor: '#e15759' },
    ],
    links: [
      { source: 'CA', target: 'Marge brute', value: Math.max(margeBrute, 1) },
      { source: 'Marge brute', target: 'Résultat net', value: Math.max(Math.abs(resultatNet), 1) },
    ],
  }

  return (
    <div className="sankey-wrapper">
      <div className="sankey-legend">
        <span>CA : {formatValue(ca)}</span>
        <span>Marge brute : {formatValue(margeBrute)}</span>
        <span>Résultat net : {formatValue(resultatNet)}</span>
      </div>
      <div style={{ height: 300 }}>
        <ResponsiveSankey
          data={data}
          margin={{ top: 20, right: 160, bottom: 20, left: 20 }}
          align="justify"
          colors={{ scheme: 'category10' }}
          nodeOpacity={1}
          nodeThickness={18}
          nodeBorderWidth={0}
          linkOpacity={0.5}
          linkHoverOpacity={0.8}
          linkContract={3}
          enableLinkGradient
          labelPosition="outside"
          labelOrientation="horizontal"
          labelPadding={16}
        />
      </div>
    </div>
  )
}
