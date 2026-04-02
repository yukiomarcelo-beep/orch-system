"""
MYO SYSTEM — CostTracker v3.0 (FINAL)
=======================================
Versão consolidada. Não precisa de mais iteração antes de integrar.

Consenso Claude + GPT — todas as iterações incorporadas:
  v1 → base funcional
  v2 → data_confidence, business_id, engine_name
  v3 → run_type, tenant_mode, margin_alert, health_check refinado

ONDE INTEGRAR (ordem de prioridade):
  1. agents/llm_router.py
  2. agents/claude_runner.py
  3. core/orch_core.py
  4. engines/financial_engine.py
  5. engines/opportunity_pipeline.py

PASTA RECOMENDADA:
  myo_system/observability/cost_tracker.py

USO:
  from observability.cost_tracker import tracker

  with tracker.track(
      agent="finance_agent",
      model="claude-sonnet-4-6",
      action="calculate_margins",
      run_id="opp_a3f2",
      business_id="bellaflow",
      engine_name="financial_engine",
      confidence="observed",
      run_type="client_delivery",
      tenant_mode="internal_portfolio",
  ) as t:
      response = call_llm(prompt)
      t.set_tokens(input=1200, output=400)
"""

import json
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional, Literal
from dataclasses import dataclass, field, asdict

# ── TIPOS ──────────────────────────────────────────────────────────────────────
DataConfidence = Literal["simulated", "observed", "validated"]
RunType        = Literal["diagnostic", "simulation", "internal_test",
                          "client_delivery", "internal_ops"]
TenantMode     = Literal["internal_portfolio", "external_client"]

# ── CUSTOS POR MODELO (USD / 1M tokens) ───────────────────────────────────────
MODEL_COSTS: dict[str, dict[str, float]] = {
    "claude-opus-4-6":   {"input": 15.00, "output": 75.00},
    "claude-sonnet-4-6": {"input": 3.00,  "output": 15.00},
    "claude-haiku-4-5":  {"input": 0.80,  "output": 4.00},
    "gpt-4o":            {"input": 2.50,  "output": 10.00},
    "gpt-4o-mini":       {"input": 0.15,  "output": 0.60},
    "gpt-4-turbo":       {"input": 10.00, "output": 30.00},
    "perplexity-online": {"input": 5.00,  "output": 5.00},
    "unknown":           {"input": 3.00,  "output": 15.00},
}

LOG_PATH  = Path("logs/cost_tracker.jsonl")
BRL_RATE  = 5.70

ALERT = {
    "cost_per_call_usd":     0.10,
    "cost_per_hour_usd":     1.00,
    "simulated_ratio":       0.30,
    "projected_monthly_usd": 200.0,
    "error_rate_pct":        15.0,
}


@dataclass
class CostEntry:
    entry_id:    str = field(default_factory=lambda: str(uuid.uuid4())[:8])
    timestamp:   str = field(default_factory=lambda: datetime.now().isoformat())
    run_id:      Optional[str] = None
    business_id: Optional[str] = None
    engine_name: Optional[str] = None
    agent:       str = "unknown"
    model:       str = "unknown"
    action:      str = ""
    input_tokens:  int   = 0
    output_tokens: int   = 0
    cost_usd:      float = 0.0
    duration_ms:   float = 0.0
    data_confidence: str = "observed"
    run_type:        str = "internal_ops"
    tenant_mode:     str = "internal_portfolio"
    status:        str  = "success"
    error_message: str  = ""
    metadata:      dict = field(default_factory=dict)

    def calculate_cost(self) -> float:
        p = MODEL_COSTS.get(self.model, MODEL_COSTS["unknown"])
        self.cost_usd = round(
            (self.input_tokens  / 1_000_000) * p["input"] +
            (self.output_tokens / 1_000_000) * p["output"], 6)
        return self.cost_usd

    def is_real(self)     -> bool: return self.data_confidence in ("observed", "validated")
    def is_billable(self) -> bool: return self.run_type == "client_delivery"
    def is_external(self) -> bool: return self.tenant_mode == "external_client"


class _Ctx:
    def __init__(self, tracker, **kw):
        self._t = tracker
        self._e = CostEntry(**{k: v for k, v in kw.items()
                               if k in CostEntry.__dataclass_fields__})
        self._s = None

    def set_tokens(self, input: int, output: int):
        self._e.input_tokens = input
        self._e.output_tokens = output

    def set_status(self, s: str, err: str = ""):
        self._e.status = s
        self._e.error_message = err[:500]

    def set_confidence(self, c: DataConfidence):
        self._e.data_confidence = c

    def set_metadata(self, **kw):
        self._e.metadata.update(kw)

    def __enter__(self):
        self._s = time.perf_counter()
        return self

    def __exit__(self, et, ev, tb):
        self._e.duration_ms = round((time.perf_counter() - self._s) * 1000, 2)
        if et:
            self._e.status = "error"
            self._e.error_message = str(ev)[:500]
        self._e.calculate_cost()
        self._t._write(self._e)
        return False


class CostTracker:
    """Singleton — from observability.cost_tracker import tracker"""

    def __init__(self):
        LOG_PATH.parent.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def track(self,
              agent:       str,
              model:       str,
              action:      str           = "",
              run_id:      Optional[str] = None,
              business_id: Optional[str] = None,
              engine_name: Optional[str] = None,
              confidence:  DataConfidence = "observed",
              run_type:    RunType        = "internal_ops",
              tenant_mode: TenantMode     = "internal_portfolio"):
        with _Ctx(self, agent=agent, model=model, action=action,
                  run_id=run_id, business_id=business_id,
                  engine_name=engine_name, data_confidence=confidence,
                  run_type=run_type, tenant_mode=tenant_mode) as ctx:
            yield ctx

    def log(self, agent: str, model: str,
            input_tokens: int, output_tokens: int, **kw) -> CostEntry:
        e = CostEntry(agent=agent, model=model,
                      input_tokens=input_tokens,
                      output_tokens=output_tokens, **{
                          k: v for k, v in kw.items()
                          if k in CostEntry.__dataclass_fields__})
        e.calculate_cost()
        self._write(e)
        return e

    # ── RELATÓRIOS ─────────────────────────────────────────────────────────

    def report(self, hours: int = 24) -> dict:
        es      = self._load(hours)
        real    = [e for e in es if e.is_real()]
        bill    = [e for e in es if e.is_billable()]
        simul   = [e for e in es if not e.is_real()]
        errors  = [e for e in es if e.status == "error"]
        cr      = sum(e.cost_usd for e in real)
        cb      = sum(e.cost_usd for e in bill)
        ca      = sum(e.cost_usd for e in es)
        simr    = len(simul) / max(len(es), 1)

        r = {
            "period_hours":          hours,
            "total_calls":           len(es),
            "real_calls":            len(real),
            "simulated_calls":       len(simul),
            "billable_calls":        len(bill),
            "simulated_ratio_pct":   round(simr * 100, 1),
            "cost_real_usd":         round(cr, 4),
            "cost_real_brl":         round(cr * BRL_RATE, 2),
            "cost_billable_usd":     round(cb, 4),
            "cost_all_usd":          round(ca, 4),
            "errors":                len(errors),
            "error_rate_pct":        round(len(errors) / max(len(es), 1) * 100, 1),
            "projected_monthly_usd": round(cr / hours * 24 * 30, 2),
            "margin_alert":          cb < cr,
        }
        self._print(r)
        if simr > ALERT["simulated_ratio"]:
            print(f"⚠️  {r['simulated_ratio_pct']}% simulados — projeção pode estar errada")
        if r["margin_alert"]:
            print("⚠️  ALERTA: custo de entrega > custo faturável registrado")
        return r

    def report_by_business(self, hours: int = 24) -> dict:
        return self._group("business_id", hours, "Negócio / Produto")

    def report_by_engine(self, hours: int = 24) -> dict:
        return self._group("engine_name", hours, "Engine")

    def report_by_run_type(self, hours: int = 24) -> dict:
        return self._group("run_type", hours, "Tipo de Run")

    def report_by_tenant(self, hours: int = 24) -> dict:
        return self._group("tenant_mode", hours, "Tenant")

    def report_by_confidence(self, hours: int = 24) -> dict:
        es, out = self._load(hours), {}
        for e in es:
            out.setdefault(e.data_confidence, {"calls": 0, "cost_usd": 0.0})
            out[e.data_confidence]["calls"]    += 1
            out[e.data_confidence]["cost_usd"] += e.cost_usd
        icons = {"validated": "✅", "observed": "👁 ", "simulated": "🔮"}
        print(f"\n🎯 CONFIANÇA DOS DADOS (últimas {hours}h)")
        print("─" * 50)
        for c, d in out.items():
            print(f"  {icons.get(c,'?')} {c:<15} {d['calls']} calls  "
                  f"${round(d['cost_usd'],4)}")
        print("─" * 50)
        return out

    def get_run_cost(self, run_id: str, only_real: bool = True) -> dict:
        es = [e for e in self._load(720) if e.run_id == run_id]
        if only_real:
            es = [e for e in es if e.is_real()]
        return {
            "run_id":      run_id,
            "calls":       len(es),
            "cost_usd":    round(sum(e.cost_usd for e in es), 6),
            "by_agent":    self._agg(es, "agent"),
            "by_engine":   self._agg(es, "engine_name"),
            "by_run_type": self._agg(es, "run_type"),
        }

    def health_check(self) -> dict:
        r1  = self.report(hours=1)
        r24 = self.report(hours=24)
        issues = []
        if r1["cost_real_usd"]         > ALERT["cost_per_hour_usd"]:
            issues.append(f"Custo/hora: ${r1['cost_real_usd']:.2f}")
        if r24["simulated_ratio_pct"]  > ALERT["simulated_ratio"] * 100:
            issues.append(f"Simulados: {r24['simulated_ratio_pct']}%")
        if r24["error_rate_pct"]       > ALERT["error_rate_pct"]:
            issues.append(f"Taxa de erro: {r24['error_rate_pct']}%")
        if r24["projected_monthly_usd"] > ALERT["projected_monthly_usd"]:
            issues.append(f"Projeção mensal: ${r24['projected_monthly_usd']:.0f}")
        if r24["margin_alert"]:
            issues.append("Custo entrega > custo faturável")
        status = "ok" if not issues else "warning" if len(issues) < 3 else "critical"
        icon   = {"ok": "✅", "warning": "⚠️ ", "critical": "🚨"}[status]
        print(f"\n{icon} HEALTH CHECK: {status.upper()}")
        for i in issues: print(f"   → {i}")
        if not issues:   print("   Tudo dentro dos limites.")
        return {"status": status, "issues": issues}

    # ── INTERNO ────────────────────────────────────────────────────────────

    def _write(self, e: CostEntry):
        with open(LOG_PATH, "a") as f:
            f.write(json.dumps(asdict(e)) + "\n")
        if e.cost_usd > ALERT["cost_per_call_usd"]:
            lbl = "🔮 SIM" if not e.is_real() else "💰 REAL"
            print(f"⚠️  [{lbl}] {e.agent}/{e.engine_name} "
                  f"${e.cost_usd:.4f} ({e.model})")

    def _load(self, hours: int = 24) -> list[CostEntry]:
        if not LOG_PATH.exists(): return []
        cutoff = datetime.now() - timedelta(hours=hours)
        out = []
        with open(LOG_PATH) as f:
            for line in f:
                try:
                    d = json.loads(line.strip())
                    if datetime.fromisoformat(d["timestamp"]) >= cutoff:
                        out.append(CostEntry(**d))
                except Exception: continue
        return out

    def _group(self, attr: str, hours: int, label: str) -> dict:
        grouped = self._agg(self._load(hours), attr)
        print(f"\n📊 {label.upper()} (últimas {hours}h)")
        print("─" * 65)
        for k, d in sorted(grouped.items(),
                            key=lambda x: x[1]["cost_real"], reverse=True):
            st = f" 🔮{d['sim']}" if d["sim"] else ""
            print(f"  {(k or 'N/A'):<30} ${d['cost_real']:<9.4f} "
                  f"{d['calls']} calls  {d['errors']} erros{st}")
        print("─" * 65)
        return grouped

    def _agg(self, es: list[CostEntry], attr: str) -> dict:
        out: dict = {}
        for e in es:
            k = getattr(e, attr, None) or "unknown"
            if k not in out:
                out[k] = {"calls":0,"errors":0,"cost_real":0.0,
                           "cost_all":0.0,"sim":0,"ext":0}
            out[k]["calls"]    += 1
            out[k]["cost_all"] += e.cost_usd
            if e.is_real():     out[k]["cost_real"] += e.cost_usd
            else:               out[k]["sim"]        += 1
            if e.is_external(): out[k]["ext"]        += 1
            if e.status == "error": out[k]["errors"] += 1
        return out

    def _print(self, r: dict):
        print("\n" + "═"*62)
        print("💰 MYO COST TRACKER v3.0")
        print("═"*62)
        print(f"  Período:          últimas {r['period_hours']}h")
        print(f"  Total calls:      {r['total_calls']}  "
              f"({r['real_calls']} reais · {r['simulated_calls']} simulados)")
        print(f"  Custo REAL:       ${r['cost_real_usd']}  "
              f"(R${r['cost_real_brl']})")
        print(f"  Custo faturável:  ${r['cost_billable_usd']}")
        print(f"  Custo total:      ${r['cost_all_usd']}")
        print(f"  Simulados:        {r['simulated_ratio_pct']}%")
        print(f"  Taxa de erro:     {r['error_rate_pct']}%")
        print(f"  Projeção mensal:  ${r['projected_monthly_usd']}")
        print("═"*62 + "\n")


tracker = CostTracker()
