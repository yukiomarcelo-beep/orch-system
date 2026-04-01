from core.orchestrator import run_pipeline

if __name__ == "__main__":
    topic = "tendências de mercado"
    result = run_pipeline(topic)
    print(result)
