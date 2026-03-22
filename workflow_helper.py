from cozepy import COZE_CN_BASE_URL
import os
import time
import loguru
# 官方coze SDK python [cozepy](https://github.com/coze-dev/coze-py)
from cozepy import Coze, TokenAuth, Stream, WorkflowEvent, WorkflowEventType  # noqa

# ------------------------------------------------------
# 作者: 曾星航
# 更新：2025/9/11
# 功能：合同工作流后端问答服务入口
# ------------------------------------------------


class Workflow_helper():
    def __init__(self):

        # 7542406751267029046 合同审批workflow

        self.coze_api_token = 'sat_1R2fSBGVXC2qfvWT8FEiKkaemopvcDBVRAFx3jf80QvRUaHLDJB7Q6PZ4HuuNuGN'

        # 永久 access token sat_1R2fSBGVXC2qfvWT8FEiKkaemopvcDBVRAFx3jf80QvRUaHLDJB7Q6PZ4HuuNuGN
        self.coze_api_base = COZE_CN_BASE_URL

        # 默认基础地址
        self.coze = Coze(auth=TokenAuth(token=self.coze_api_token),
                         base_url=self.coze_api_base)

    def stream_method(self, stream: Stream[WorkflowEvent]):

        full_content = ''
        for event in stream:
            if event.event == WorkflowEventType.MESSAGE:
                content = event.message.content
                # loguru.logger.info(f"got message:{content}")
                full_content += content
                yield content
            elif event.event == WorkflowEventType.ERROR:
                loguru.logger.error(f"got error:{event.error}")
                yield f"错误: {event.error}"
            elif event.event == WorkflowEventType.INTERRUPT:
                for chunk in self.stream_method(
                    self.coze.workflows.runs.resume(
                        workflow_id=self.workflow_id,
                        event_id=event.interrupt.interrupt_data.event_id,
                        resume_data="hey",
                        interrupt_type=event.interrupt.interrupt_data.type,
                    )
                ):
                    yield chunk
        # yield {"full_content": full_content}

    def ask(self, task_content, workflow_id):
        self.workflow_id = workflow_id
        stream = self.coze.workflows.runs.stream(
            workflow_id=self.workflow_id,
            parameters={
                "input": task_content,
            }

        )

        return self.stream_method(stream)


workflow_helper = Workflow_helper()
if __name__ == "__main__":
    content_task = "hello"
    workflow_id = "7552729187959636003"
    # 7552729187959636003  测试用
    for chunk in workflow_helper.ask(content_task, workflow_id):
        print(chunk)
