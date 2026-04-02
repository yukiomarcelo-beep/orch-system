"""
MYO SYSTEM — ExecutionTrace v3.0 (FINAL)
==========================================
Versão consolidada. Não precisa de mais iteração antes de integrar.

Consenso Claude + GPT — todas as iterações incorporadas:
  v1 → rastreamento básico de runs e steps
  v2 → StepDependency, ApprovalRecord, cadeia de etapas
  v3 → decision_source, rollback_hint, erros silenciosos

ONDE INTEGRAR (ordem de prioridade):
  1. core/master_controller.py
  2. core/orchestrator.py
  3. engines/execution_engine.py
  4. fluxo de aprovação humana
  5. engines/financial_engine.py (decisões CFO)

PASTA RECOMENDADA:
  myo_system/observability/execution_trace.py

USO:
  from observability.execution_trace import tracer

  run_id = tracer.start_run("opportunity_pipeline",
                             objective="BellaFlow Q2",
                             business_id="bellaflow")

  tracer.step(run_id, agent="research_agent",
              action="web_search", status="success",
              prev_step="pipeline_init",
              rollback_hint="retry_safe")

  tracer.decision(run_id, component="AI_CFO",
                  decision="BLOCK",
                  decision_source="ai_cfo",
                  action_proposed="Escalar paid",
                  estimated_cost_usd=450.0,
                  risk_level="high",
                  requires_human_approval=True)

  tracer.diagnose_stuck_pipelines()
  tracer.pending_approvals_report()
"""

import json
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from dataclasses import dataclass, field, asdict
from typing import Optional, Literal

# ── TIPOS ──────────────────────────────────────────────────────────────────────
DecisionSource = Literal[
    "ai_cfo",           # bloqueado/aprovado pelo AI CFO
    "policy_engine",    # regra de governança automática
    "human_override",   # humano forçou decisão
    "manual_rule",      # regra hard-coded no sistema
]

RollbackHint = Literal[
    "no_rollback",              # ação sem efeito colateral, sem necessidade
    "retry_safe",               # pode repetir sem risco
    "revert_status_only",       # reverter apenas status no DB
    "manual_intervention_required",  # requer ação humana para desfazer
    "irreversible",             # não pode ser desfeito — exige aprovação prévia
]

# ── PATHS ──────────────────────────────────────────────────────────────────────
TRACE_PATH = Path("logs/execution_trace.jsonl")
RUN_INDEX  = Path("logs/run_index.json")

STUCK_MINUTES = 30


# ── DATACLASSES ────────────────────────────────────────────────────────────────

@dataclass
class ApprovalRecord:
    requires_approval:  bool           = False
    action_proposed:    str            = ""
    estimated_cost_usd: float          = 0.0
    risk_level:         str            = "low"
    decision_source:    str            = "ai_cfo"       # NOVO v3.0
    approved:           Optional[bool] = None
    approved_by:        Optional[str]  = None
    approved_at:        Optional[str]  = None
    rejection_reason:   Optional[str]  = None

    def is_pending(self) -> bool:
        return self.requires_approval and self.approved is None

    def summary(self) -> str:
        if not self.requires_approval: return "auto"
        if self.is_pending():
            return f"PENDENTE [{self.decision_source}] — {self.action_proposed[:40]}"
        if self.approved:
            return f"APROVADO por {self.approved_by} ({self.decision_source})"
        return f"REJEITADO: {self.rejection_reason}"


@dataclass
class StepDependency:
    prev_step:       Optional[str]  = None
    prev_agent:      Optional[str]  = None
    prev_status:     Optional[str]  = None
    prev_output:     Optional[str]  = None
    dependency_met:  bool           = True
    blocking_reason: Optional[str]  = None


@dataclass
class TraceEvent:
    event_id:    str = field(default_factory=lambda: str(uuid.uuid4())[:12])
    run_id:      str = ""
    timestamp:   str = field(default_factory=lambda: datetime.now().isoformat())
    event_type:  str = "step"
    agent:       str = ""
    component:   str = ""
    engine_name: str = ""
    action:      str = ""
    status:      str = "success"
    duration_ms: float = 0.0
    retries:     int   = 0
    error_message: str  = ""
    error_silent:  bool = False
    input_summary:  str = ""
    output_summary: str = ""
    sequence:       int = 0
    rollback_hint:  str = "no_rollback"   # NOVO v3.0
    dependency:  Optional[dict] = None
    approval:    Optional[dict] = None
    data:        dict = field(default_factory=dict)


@dataclass
class RunRecord:
    run_id:       str
    pipeline:     str
    objective:    str
    business_id:  Optional[str] = None
    status:       str           = "running"
    started_at:   str = field(default_factory=lambda: datetime.now().isoformat())
    ended_at:     Optional[str] = None
    total_steps:  int   = 0
    failed_steps: int   = 0
    retry_count:  int   = 0
    progress_pct: float = 0.0
    step_chain:   list  = field(default_factory=list)
    last_step:    str   = ""
    last_agent:   str   = ""
    last_ts:      str   = ""
    pending_approvals: list = field(default_factory=list)
    metadata:     dict  = field(default_factory=dict)


# ── TRACER PRINCIPAL ───────────────────────────────────────────────────────────

class ExecutionTracer:
    """Singleton — from observability.execution_trace import tracer"""

    def __init__(self):
        TRACE_PATH.parent.mkdir(parents=True, exist_ok=True)
        self._runs: dict[str, RunRecord] = {}
        self._seq:  dict[str, int]       = {}
        self._load_active()

    # ── CICLO DE VIDA ───────────────────────────────────────────────────────

    def start_run(self, pipeline: str, objective: str = "",
                  run_id: Optional[str] = None,
                  business_id: Optional[str] = None,
                  **meta) -> str:
        run_id = run_id or f"{pipeline[:8]}_{str(uuid.uuid4())[:6]}"
        r = RunRecord(run_id=run_id, pipeline=pipeline,
                      objective=objective, business_id=business_id,
                      metadata=meta)
        self._runs[run_id] = r
        self._seq[run_id]  = 0
        self._save()
        self._write(TraceEvent(
            run_id=run_id, event_type="run_start",
            action=f"START:{pipeline}",
            data={"objective": objective, "business_id": business_id, **meta},
        ))
        print(f"▶  [{run_id}] {pipeline}"
              + (f" — {objective[:60]}" if objective else "")
              + (f"  ({business_id})" if business_id else ""))
        return run_id

    def end_run(self, run_id: str, status: str = "completed", summary: str = ""):
        r = self._runs.get(run_id)
        if not r: return
        r.status   = status
        r.ended_at = datetime.now().isoformat()
        if status == "completed": r.progress_pct = 100.0
        if r.pending_approvals:
            print(f"⚠️  {len(r.pending_approvals)} aprovação(ões) pendente(s) "
                  f"ao encerrar [{run_id}]")
        self._write(TraceEvent(
            run_id=run_id, event_type="run_end",
            status=status, output_summary=summary,
            data=asdict(r),
        ))
        icon = "✅" if status == "completed" else "❌"
        print(f"{icon} [{run_id}] {status.upper()} — "
              f"{r.total_steps} steps · {r.retry_count} retries · "
              f"{r.failed_steps} erros")
        self._save()

    # ── EVENTOS ─────────────────────────────────────────────────────────────

    def step(self, run_id: str, agent: str, action: str,
             status:         str   = "success",
             input_summary:  str   = "",
             output_summary: str   = "",
             duration_ms:    float = 0.0,
             error_message:  str   = "",
             error_silent:   bool  = False,
             retries:        int   = 0,
             engine_name:    str   = "",
             rollback_hint:  RollbackHint = "no_rollback",   # NOVO v3.0
             prev_step:      Optional[str] = None,
             prev_agent:     Optional[str] = None,
             prev_status:    Optional[str] = None,
             prev_output:    Optional[str] = None,
             dependency_met: bool = True,
             blocking_reason: Optional[str] = None,
             **data):

        r = self._runs.get(run_id)
        if r:
            r.total_steps += 1
            r.last_step = action; r.last_agent = agent
            r.last_ts = datetime.now().isoformat()
            r.step_chain.append({
                "agent": agent, "action": action, "status": status,
                "ts": r.last_ts, "retries": retries,
                "rollback_hint": rollback_hint,
            })
            if status == "error": r.failed_steps += 1
            if retries:           r.retry_count  += retries

        self._seq[run_id] = self._seq.get(run_id, 0) + 1

        dep = StepDependency(
            prev_step=prev_step, prev_agent=prev_agent,
            prev_status=prev_status, prev_output=prev_output,
            dependency_met=dependency_met, blocking_reason=blocking_reason,
        ) if prev_step else None

        self._write(TraceEvent(
            run_id=run_id, event_type="step",
            agent=agent, engine_name=engine_name, action=action,
            status=status, duration_ms=duration_ms,
            retries=retries, error_message=error_message[:500],
            error_silent=error_silent,
            input_summary=input_summary[:200],
            output_summary=output_summary[:200],
            rollback_hint=rollback_hint,
            sequence=self._seq.get(run_id, 0),
            dependency=asdict(dep) if dep else None,
            data=data,
        ))

        icons = {"success":"✓","error":"✗","blocked":"⊘","timeout":"⏱","skipped":"·"}
        icon = icons.get(status, "?")
        rb_tag = f" [{rollback_hint}]" if rollback_hint != "no_rollback" else ""
        dep_tag = f" ← {prev_agent}:{prev_step}" if prev_step else ""
        print(f"  {icon} [{agent}] {action}{rb_tag}{dep_tag}")
        if error_message:  print(f"     ↳ {error_message[:100]}")
        if not dependency_met: print(f"     ↳ BLOQUEADO: {blocking_reason}")
        if error_silent:   print(f"     ↳ ⚠️  ERRO SILENCIOSO")

    def decision(self, run_id: str, component: str,
                 decision: str,
                 reason:   str   = "",
                 # ApprovalRecord fields
                 action_proposed:    str   = "",
                 estimated_cost_usd: float = 0.0,
                 risk_level:         str   = "low",
                 decision_source:    DecisionSource = "ai_cfo",   # NOVO v3.0
                 requires_human_approval: bool = False,
                 approved_by:        Optional[str] = None,
                 approved_at:        Optional[str] = None,
                 rejection_reason:   Optional[str] = None,
                 **data):

        approved = None
        if requires_human_approval:
            if approved_by:       approved = True
            elif rejection_reason: approved = False

        ap = ApprovalRecord(
            requires_approval=requires_human_approval,
            action_proposed=action_proposed,
            estimated_cost_usd=estimated_cost_usd,
            risk_level=risk_level,
            decision_source=decision_source,
            approved=approved,
            approved_by=approved_by,
            approved_at=approved_at,
            rejection_reason=rejection_reason,
        )

        r = self._runs.get(run_id)
        if r and ap.is_pending():
            r.pending_approvals.append({
                "component": component,
                "action": action_proposed,
                "risk": risk_level,
                "cost": estimated_cost_usd,
                "source": decision_source,
            })

        self._write(TraceEvent(
            run_id=run_id, event_type="decision",
            component=component,
            action=f"DECISION:{decision}",
            status="blocked" if decision == "BLOCK" else "success",
            output_summary=reason,
            approval=asdict(ap),
            data={"decision": decision, "reason": reason,
                  "decision_source": decision_source, **data},
            sequence=self._seq.get(run_id, 0),
        ))

        icons = {"BLOCK":"🚫","APPROVE":"✅","QUEUE":"⏸","ESCALATE":"📤"}
        print(f"{icons.get(decision,'◆')} [{component}|{decision_source}] "
              f"{decision} — {reason[:70]}")
        if requires_human_approval:
            if ap.is_pending():
                print(f"   ⏳ PENDENTE — risco: {risk_level} · "
                      f"${estimated_cost_usd:.2f} · fonte: {decision_source}")
                print(f"   Ação: {action_proposed[:80]}")
            else:
                print(f"   {ap.summary()}")

    def retry(self, run_id: str, agent: str, action: str,
              attempt: int, reason: str = ""):
        r = self._runs.get(run_id)
        if r: r.retry_count += 1
        self._write(TraceEvent(
            run_id=run_id, event_type="retry",
            agent=agent, action=f"RETRY:{action}",
            retries=attempt, status="pending",
            error_message=reason,
            sequence=self._seq.get(run_id, 0),
        ))
        print(f"  ↻ [{agent}] retry #{attempt} — {action}: {reason[:60]}")

    def update_progress(self, run_id: str, pct: float):
        if run_id in self._runs:
            self._runs[run_id].progress_pct = pct

    # ── DIAGNÓSTICO ─────────────────────────────────────────────────────────

    def diagnose_stuck_pipelines(self, minutes: int = STUCK_MINUTES) -> list:
        """
        Diagnóstico completo — cadeia de etapas, erros silenciosos,
        dependências bloqueadas, rollback hints, aprovações pendentes.
        """
        print("\n" + "═"*65)
        print("🔍 DIAGNÓSTICO — PIPELINES TRAVADOS")
        print("═"*65)

        cutoff = datetime.now() - timedelta(minutes=minutes)
        stuck  = [r for r in self._runs.values()
                  if r.status == "running" and
                  datetime.fromisoformat(r.started_at) < cutoff]

        if not stuck:
            print("  ✅ Nenhum pipeline travado.")
        else:
            for r in stuck:
                started   = datetime.fromisoformat(r.started_at)
                mins_tot  = int((datetime.now() - started).total_seconds() / 60)
                last_ts   = datetime.fromisoformat(r.last_ts) if r.last_ts else started
                mins_idle = int((datetime.now() - last_ts).total_seconds() / 60)

                print(f"\n  ❌ TRAVADO: [{r.run_id}]")
                if r.business_id: print(f"     Negócio:      {r.business_id}")
                print(f"     Pipeline:     {r.pipeline}")
                print(f"     Objetivo:     {r.objective[:60]}")
                print(f"     Total:        {mins_tot}min rodando")
                print(f"     Idle:         {mins_idle}min sem atividade")
                print(f"     Progresso:    {r.progress_pct:.0f}%")
                print(f"     Retries:      {r.retry_count}")
                print(f"     Erros:        {r.failed_steps}/{r.total_steps}")

                # Cadeia de etapas
                if r.step_chain:
                    print(f"\n     CADEIA (últimas 5 etapas):")
                    for i, s in enumerate(r.step_chain[-5:]):
                        is_last = i == len(r.step_chain[-5:]) - 1
                        arrow   = "⚠" if is_last else "→"
                        si      = {"success":"✓","error":"✗","timeout":"⏱"}.get(
                                   s["status"],"?")
                        rb      = f" [{s.get('rollback_hint','')}]" \
                                  if s.get("rollback_hint","no_rollback") != "no_rollback" else ""
                        rt      = f" [{s['retries']}x retry]" if s.get("retries") else ""
                        print(f"       {arrow} [{s['agent']}] {s['action']} "
                              f"{si}{rb}{rt}")
                    last = r.step_chain[-1]
                    print(f"\n     ↳ TRAVADO EM: [{last['agent']}] → {last['action']}")
                    rb = last.get("rollback_hint", "no_rollback")
                    if rb != "no_rollback":
                        print(f"     ↳ ROLLBACK: {rb}")

                # Erros silenciosos
                events  = self._events_for_run(r.run_id)
                silent  = [e for e in events if e.error_silent]
                if silent:
                    print(f"\n     ⚠️  ERROS SILENCIOSOS ({len(silent)}):")
                    for s in silent[-3:]:
                        print(f"        [{s.agent}] {s.action}: "
                              f"{s.error_message[:60]}")

                # Aprovações pendentes
                if r.pending_approvals:
                    print(f"\n     ⏳ APROVAÇÕES PENDENTES ({len(r.pending_approvals)}):")
                    for ap in r.pending_approvals:
                        print(f"        [{ap['source']}] {ap['action'][:50]}"
                              f"  risco:{ap['risk']} · ${ap['cost']:.2f}")

        print("═"*65 + "\n")
        return stuck

    def print_run_trace(self, run_id: str):
        """Timeline completa com dependências, aprovações e rollback hints."""
        events = sorted(self._events_for_run(run_id), key=lambda e: e.sequence)
        if not events:
            print(f"Sem eventos: {run_id}"); return

        print(f"\n{'═'*65}")
        print(f"📋 TRACE — {run_id}")
        print(f"{'═'*65}")
        for e in events:
            ts   = e.timestamp[11:19]
            icon = {"success":"✓","error":"✗","blocked":"⊘",
                    "run_start":"▶","run_end":"■","pending":"↻"}.get(
                       e.status or e.event_type, "·")
            name = e.agent or e.component or "system"
            rb   = f" [{e.rollback_hint}]" \
                   if e.rollback_hint != "no_rollback" else ""
            print(f"  {ts}  {icon}  [{name:<22}] {e.action}{rb}")

            if e.error_message:   print(f"              └─ {e.error_message[:100]}")
            if e.error_silent:    print(f"              └─ ⚠️  SILENCIOSO")
            if e.retries:         print(f"              └─ retries: {e.retries}")

            if e.dependency and e.dependency.get("prev_step"):
                d = e.dependency
                ok = "✓" if d["dependency_met"] else "✗"
                print(f"              └─ dep: [{d['prev_agent']}] "
                      f"{d['prev_step']} {ok}")
                if not d["dependency_met"]:
                    print(f"                 BLOQUEADO: {d['blocking_reason']}")

            if e.approval and e.approval.get("requires_approval"):
                a = e.approval
                src = a.get("decision_source", "?")
                if a["approved"] is None:
                    print(f"              └─ ⏳ PENDENTE [{src}] "
                          f"risco:{a['risk_level']} ${a['estimated_cost_usd']:.2f}")
                elif a["approved"]:
                    print(f"              └─ ✅ {a['approved_by']} [{src}]")
                else:
                    print(f"              └─ ❌ {a['rejection_reason']} [{src}]")

        print(f"{'═'*65}\n")

    def error_hotspots(self, hours: int = 24) -> dict:
        events = self._load_events(hours)
        spots: dict = {}
        for e in events:
            if e.status != "error": continue
            k = f"{e.agent or e.component}::{e.action.split(':')[0]}"
            if k not in spots:
                spots[k] = {"count":0,"silent":0,"last":"","rollbacks":{}}
            spots[k]["count"]  += 1
            if e.error_silent:  spots[k]["silent"] += 1
            if e.error_message: spots[k]["last"] = e.error_message[:80]
            rb = e.rollback_hint
            spots[k]["rollbacks"][rb] = spots[k]["rollbacks"].get(rb, 0) + 1

        if spots:
            print(f"\n🔥 HOTSPOTS DE ERRO (últimas {hours}h)")
            print("─"*65)
            for k, v in sorted(spots.items(),
                                key=lambda x: x[1]["count"], reverse=True)[:10]:
                s_tag = f" ({v['silent']} silenciosos)" if v["silent"] else ""
                rb_str = ", ".join(f"{r}:{c}" for r, c in v["rollbacks"].items())
                print(f"  {k:<38} {v['count']} erros{s_tag}")
                if rb_str:        print(f"    rollback: {rb_str}")
                if v["last"]:     print(f"    último:   {v['last']}")
            print("─"*65)
        return dict(sorted(spots.items(),
                           key=lambda x: x[1]["count"], reverse=True))

    def pending_approvals_report(self) -> list:
        """Lista todas as aprovações pendentes — com fonte da decisão."""
        pending = []
        for run_id, r in self._runs.items():
            if r.status == "running" and r.pending_approvals:
                for ap in r.pending_approvals:
                    pending.append({**ap, "run_id": run_id,
                                    "pipeline": r.pipeline,
                                    "business_id": r.business_id})

        if pending:
            print(f"\n⏳ APROVAÇÕES PENDENTES ({len(pending)})")
            print("─"*65)
            for ap in pending:
                print(f"  [{ap['run_id']}] {ap['pipeline']}"
                      + (f" ({ap['business_id']})" if ap.get("business_id") else ""))
                print(f"    Ação:   {ap['action'][:60]}")
                print(f"    Fonte:  {ap.get('source','?')}"
                      f"  Risco: {ap['risk']}"
                      f"  Custo: ${ap['cost']:.2f}")
            print("─"*65)
        else:
            print("✅ Nenhuma aprovação pendente.")
        return pending

    # ── INTERNO ─────────────────────────────────────────────────────────────

    def _write(self, e: TraceEvent):
        with open(TRACE_PATH, "a") as f:
            f.write(json.dumps(asdict(e)) + "\n")

    def _load_events(self, hours: int = 24) -> list[TraceEvent]:
        if not TRACE_PATH.exists(): return []
        cutoff = datetime.now() - timedelta(hours=hours)
        out = []
        with open(TRACE_PATH) as f:
            for line in f:
                try:
                    d = json.loads(line.strip())
                    if datetime.fromisoformat(d["timestamp"]) >= cutoff:
                        out.append(TraceEvent(**d))
                except Exception: continue
        return out

    def _events_for_run(self, run_id: str) -> list[TraceEvent]:
        if not TRACE_PATH.exists(): return []
        out = []
        with open(TRACE_PATH) as f:
            for line in f:
                try:
                    d = json.loads(line.strip())
                    if d.get("run_id") == run_id:
                        out.append(TraceEvent(**d))
                except Exception: continue
        return out

    def _save(self):
        with open(RUN_INDEX, "w") as f:
            json.dump({k: asdict(v) for k, v in self._runs.items()},
                      f, indent=2)

    def _load_active(self):
        if not RUN_INDEX.exists(): return
        try:
            with open(RUN_INDEX) as f:
                data = json.load(f)
            for rid, rec in data.items():
                if rec.get("status") == "running":
                    self._runs[rid] = RunRecord(**rec)
                    self._seq[rid]  = rec.get("total_steps", 0)
        except Exception: pass


tracer = ExecutionTracer()
