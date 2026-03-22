import asyncio
import json
from typing import AsyncIterator
import websockets
from websockets.server import WebSocketServerProtocol
from aiohttp import web
from workflow_helper import workflow_helper
from chat_helper import chat_agent
from loguru import logger


async def process_request(task: str, workflow_id: str = "", agent_id: str = "",
                          conversation_id: str = "", user_id: str = "",
                          instructions: str = ""):
    """处理请求的通用逻辑"""
    content_stream = None
    if agent_id:
        content_stream = chat_agent.ask(
            instruction=instructions, content=task, agent_id=agent_id,
            conversation_id=conversation_id, user_id=user_id)
    elif workflow_id:
        content_stream = workflow_helper.ask(task, workflow_id)
    else:
        raise ValueError("必须提供 agent_id 或 workflow_id")

    end_message = None
    chunks = []
    for chunk in content_stream:
        if type(chunk) == dict:
            end_message = chunk
            continue
        logger.info(f'生成内容：{chunk}')
        chunks.append(chunk)
        await asyncio.sleep(0.01)  # 轻微延迟

    return {"chunks": chunks, "end_message": end_message}


async def handle_websocket(websocket: WebSocketServerProtocol):
    """处理WebSocket连接"""
    try:
        async for message in websocket:
            data = json.loads(message)
            if data.get("type") == "ping":
                await websocket.send(json.dumps({"type": "pong", "timestamp": data["timestamp"]}))
                logger.info("收到心跳，回复pong")
                continue

            task = data.get("task", "")
            workflow_id = data.get("workflow_id", "")
            agent_id = data.get("agent_id", "")
            conversation_id = data.get("conversation_id", "")
            user_id = data.get("user_id", "")
            instructions = data.get("instructions", "")

            result = await process_request(task, workflow_id, agent_id,
                                           conversation_id, user_id, instructions)

            # 流式发送每个chunk
            for chunk in result["chunks"]:
                await websocket.send(json.dumps({
                    "type": "chunk",
                    "content": chunk,
                    "done": False
                }))
                await asyncio.sleep(0.15)

            # 发送结束标记
            await websocket.send(json.dumps({
                "type": "complete",
                "content": result["end_message"],
                "done": True
            }))
    except websockets.exceptions.ConnectionClosed:
        print("客户端断开连接")


async def handle_http(request: web.Request):
    """处理HTTP POST请求"""
    try:
        data = await request.json()
        task = data.get("task", "")
        workflow_id = data.get("workflow_id", "")
        agent_id = data.get("agent_id", "")
        conversation_id = data.get("conversation_id", "")
        user_id = data.get("user_id", "")
        instructions = data.get("instructions", "")

        result = await process_request(task, workflow_id, agent_id,
                                       conversation_id, user_id, instructions)

        return web.json_response({
            "success": True,
            "content": "".join(result["chunks"]),
            "metadata": result["end_message"]
        })
    except Exception as e:
        logger.error(f"HTTP请求处理错误: {e}")
        return web.json_response({
            "success": False,
            "error": str(e)
        }, status=400)


async def handle_http_stream(request: web.Request):
    """处理HTTP SSE流式请求"""
    try:
        data = await request.json()
        task = data.get("task", "")
        workflow_id = data.get("workflow_id", "")
        agent_id = data.get("agent_id", "")
        conversation_id = data.get("conversation_id", "")
        user_id = data.get("user_id", "")
        instructions = data.get("instructions", "")

        response = web.StreamResponse()
        response.content_type = "text/event-stream"
        await response.prepare(request)

        content_stream = None
        if agent_id:
            content_stream = chat_agent.ask(
                instruction=instructions, content=task, agent_id=agent_id,
                conversation_id=conversation_id, user_id=user_id)
        elif workflow_id:
            content_stream = workflow_helper.ask(task, workflow_id)
        else:
            await response.write(f"data: {json.dumps({'error': '必须提供 agent_id 或 workflow_id'})}\n\n".encode())
            await response.write(b"data: [DONE]\n\n")
            return response

        end_message = None
        for chunk in content_stream:
            if type(chunk) == dict:
                end_message = chunk
                continue
            logger.info(f'发送内容：{chunk}')
            await response.write(f"data: {json.dumps({'content': chunk, 'done': False})}\n\n".encode())
            await asyncio.sleep(0.15)

        await response.write(f"data: {json.dumps({'content': end_message, 'done': True})}\n\n".encode())
        await response.write(b"data: [DONE]\n\n")
        return response
    except Exception as e:
        logger.error(f"HTTP流式请求处理错误: {e}")
        return web.json_response({
            "success": False,
            "error": str(e)
        }, status=400)


async def health_check(_request: web.Request):
    """健康检查接口"""
    return web.json_response({"status": "ok", "service": "wechat_uni_manage_backend"})


def create_http_app():
    """创建HTTP应用"""
    app = web.Application()
    app.router.add_post("/api/chat", handle_http)
    app.router.add_post("/api/chat/stream", handle_http_stream)
    app.router.add_get("/health", health_check)
    return app


async def main():
    """同时启动WebSocket和HTTP服务器"""
    # 创建HTTP应用
    app = create_http_app()

    # 创建WebSocket服务器
    ws_server = await websockets.serve(handle_websocket, host="0.0.0.0", port=5959)

    # 创建HTTP服务器
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host="0.0.0.0", port=8080)
    await site.start()

    print("服务器已启动:")
    print("  - WebSocket: ws://0.0.0.0:5959")
    print("  - HTTP API: http://0.0.0.0:8080")
    print("  - POST /api/chat - 普通请求")
    print("  - POST /api/chat/stream - SSE流式请求")
    print("  - GET /health - 健康检查")

    # 永久运行
    await asyncio.Future()

    # 清理
    ws_server.close()
    await ws_server.wait_closed()
    await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
