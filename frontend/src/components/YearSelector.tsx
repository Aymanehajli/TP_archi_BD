interface YearSelectorProps {
  years: number[]
  selected: number
  onChange: (year: number) => void
}

export function YearSelector({ years, selected, onChange }: YearSelectorProps) {
  if (!years.length) return null
  return (
    <div className="year-selector">
      <label htmlFor="year-select">Exercice : </label>
      <select
        id="year-select"
        value={selected}
        onChange={(e) => onChange(Number(e.target.value))}
      >
        {years.map((y) => (
          <option key={y} value={y}>
            {y}
          </option>
        ))}
      </select>
    </div>
  )
}
