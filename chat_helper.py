from cozepy import Chat
import requests
import json
from loguru import logger
"""
This example is about how to use the streaming interface to start a chat request
and handle chat events
"""


class Chat_agent():
    def __init__(self):
        self.base_coze_url = "https://api.coze.cn/v3/chat"
        self.headers = {
            "Authorization": "Bearer sat_Z3qUcpUm1S6bZgGrx6y5AZPOzXvjBUupQuSc9jew1LBeD8gwEuBfF52QebLB4a5P",
            "Content-Type": "application/json"
        }

    def ask(self, instruction=None, content="你的名字是什么？", agent_id="7552806661178572863", user_id="101", is_stream=True, conversation_id=None):
        if user_id is None or user_id == "":
            user_id = "101"
        if instruction == "":
            instruction = None
        thinking_prefix = '###thinking###:'
        result_prefix = '###result###:'
        thinking_is_begin = False
        result_is_begin = False
        data = {
            "bot_id": agent_id,
            "user_id": user_id,
            "stream": is_stream,
            "additional_messages": [
                {
                    "role": "user",
                    "type": "question",
                    "content_type": "text",
                    "content": content
                }
            ],
            "custom_variables": {
                "instruction": instruction
            },
            "auto_save_history": True
        }

        try:
            if conversation_id:
                params = {
                    "conversation_id": conversation_id  # 添加查询参数
                }
                response = requests.post(
                    self.base_coze_url, params=params, json=data, headers=self.headers, stream=is_stream)
            else:
                response = requests.post(
                    self.base_coze_url, json=data, headers=self.headers, stream=is_stream)
            if response.status_code == 200:
                buffer = ""
                event_type = ""
                for line in response.iter_lines(decode_unicode=False):

                    if line:  # 忽略空行
                        try:
                            # 尝试解码行
                            decoded_line = line.decode('utf-8')
                            if "code" in decoded_line:
                                try:
                                    wrong_line = json.loads(decoded_line)
                                    logger.info(f'发生错误:{wrong_line["msg"]}')
                                except json.JSONDecodeError:
                                    logger.info(
                                        f"本次响应信息（可能包含错误信息）:{decoded_line}")

                            buffer += decoded_line + "\n"

                            # 解析 SSE 格式
                            if decoded_line.startswith("event:"):
                                event_type = decoded_line[len(
                                    "event:"):].strip()

                            elif decoded_line.startswith("data:"):
                                data_content = decoded_line[len(
                                    "data:"):].strip()
                                try:
                                    # 解析 JSON 数据
                                    data_json = json.loads(data_content)
                                    # logger.info(f"事件:{event_type}")
                                    if event_type == "conversation.message.delta" and "content" in data_json:
                                        thinking_content = data_json.get(
                                            'reasoning_content')
                                        result_content = data_json.get(
                                            "content")
                                        if thinking_content:
                                            if not thinking_is_begin:
                                                yield thinking_prefix
                                                thinking_is_begin = True
                                            yield thinking_content

                                        elif result_content:
                                            if not result_is_begin:
                                                yield result_prefix
                                                result_is_begin = True
                                            yield result_content
                                    if event_type == "conversation.chat.completed":
                                        yield data_json
                                        logger.info(
                                            f" 本次模型响应结束: {json.dumps(data_json, ensure_ascii=False, indent=2)}")

                                except json.JSONDecodeError:
                                    logger.info(f"加载json失败: {data_content}")
                            elif decoded_line == "":  # SSE 事件分隔符
                                buffer = ""  # 清空缓冲区
                        except UnicodeDecodeError as e:
                            logger.info(f"解码错误: {e}, 跳过: {line}")
                            continue  # 跳过解码错误的行

        except requests.exceptions.RequestException as e:
            logger.info(f"API 请求失败: {e}")
            raise

    def check_chat_detail(self, conversation_id=None, chat_id=None):
        url = f"{self.base_coze_url}/retrieve"
        if conversation_id:
            params = {
                "conversation_id": conversation_id,  # 添加查询参数
                "chat_id": chat_id
            }
            result = requests.get(url=url, params=params, headers=self.headers)
            return result.json()

    def check_chat_detail_list(self, conversation_id=None, chat_id=None):
        url = f"{self.base_coze_url}/message/list"
        if conversation_id:
            params = {
                "conversation_id": conversation_id,  # 添加查询参数
                "chat_id": chat_id
            }
            result = requests.get(url=url, params=params, headers=self.headers)
            return result.json()

    def cancel_chat(self, conversation_id=None, chat_id=None):
        url = f"{self.base_coze_url}/cancel"
        if conversation_id:
            data = {
                "conversation_id": conversation_id,  # 添加查询参数
                "chat_id": chat_id
            }
            result = requests.get(url=url, json=data, headers=self.headers)
            return result.json()


chat_agent = Chat_agent()

if __name__ == '__main__':
    # 7588471857893244938 北京化工大学
    # 7619310356497973286 多智能体系统
    agent_id = "7628750479685976079"
    conversation_id = "7553567196137816091"
    content = "你好"
    instruction = ""  # !!!!!!该变量会导致原本在coze上预设的系统提示词（指令）被覆盖
    for chunk in chat_agent.ask(instruction='', content=content, agent_id=agent_id, conversation_id="", user_id=""):

        print(chunk)
    # print(chat_agent.check_chat_detail_list(conversation_id="7553567196137816091", chat_id="7556538400511508515"))
    # print(chat_agent.cancel_chat(
    #     conversation_id="7553567196137816091", chat_id="7556538400511508515"))
    # 7628750479685976079 是或不是
