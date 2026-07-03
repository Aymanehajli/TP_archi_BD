interface SpinnerProps {
  label?: string
}

export function Spinner({ label = 'Chargement...' }: SpinnerProps) {
  return (
    <div className="spinner-container">
      <div className="spinner" />
      <span>{label}</span>
    </div>
  )
}
