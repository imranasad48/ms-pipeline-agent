"""Healing layer: turns a detection incident into a reviewed, validated proposal.

Deterministic code assembles the case, measures a baseline, and validates the
result; an LLM agent (claude_agent_sdk) only diagnoses and patches STAGED
copies. Nothing touches the live pipelines/ or contracts/ until a human runs `apply`, which
for a runtime pipeline validates the staged copy on the full data and installs it like a generation job.
"""
