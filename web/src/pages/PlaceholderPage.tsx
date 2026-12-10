import { Card, EmptyState } from '../components/ui'

export function PlaceholderPage({
  title,
  phase,
  description,
}: {
  title: string
  phase: string
  description: string
}) {
  return (
    <div className="space-y-4">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">{title}</h1>
        <p className="mt-0.5 text-xs text-slate-500 dark:text-slate-400">
          Scheduled for {phase}
        </p>
      </div>
      <Card>
        <EmptyState
          badge={phase}
          title={`${title} is not yet implemented`}
          description={description}
        />
      </Card>
    </div>
  )
}
