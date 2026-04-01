from agents import research_agent, analysis_agent, product_agent, executor_agent

def run_pipeline(topic):
    data = research_agent.run(topic)
    insights = analysis_agent.run(data)
    product = product_agent.run(insights)
    result = executor_agent.run(product)

    return result
