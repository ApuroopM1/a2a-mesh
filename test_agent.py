# test_agent.py
# Quick test: send one message to the agent and print the reply.

import asyncio
from google.adk.runners import InMemoryRunner
from google.genai import types
from agent import root_agent


async def main():
    runner = InMemoryRunner(agent=root_agent, app_name="a2a_mesh_test")

    # Create a session for this test run
    session = await runner.session_service.create_session(
        app_name="a2a_mesh_test",
        user_id="test_user",
    )

    # The message we send to the agent
    user_message = types.Content(
        role="user",
        parts=[types.Part(text="How many units of SKU-9011 do we have?")],
    )

    print("\n--- Sending message to agent ---\n")

    # Run the agent and print everything it produces
    async for event in runner.run_async(
        user_id="test_user",
        session_id=session.id,
        new_message=user_message,
    ):
        if event.content and event.content.parts:
            for part in event.content.parts:
                if part.text:
                    print(f"[AGENT] {part.text}")
                if part.function_call:
                    print(f"[TOOL CALL] {part.function_call.name}({dict(part.function_call.args)})")
                if part.function_response:
                    print(f"[TOOL RESULT] {part.function_response.response}")

    print("\n--- Done ---\n")


if __name__ == "__main__":
    asyncio.run(main())