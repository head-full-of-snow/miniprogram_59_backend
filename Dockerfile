# 1. 选择基础镜像：
FROM python:3.11

# 2. 设置工作目录（容器内的代码存放路径，统一路径避免混乱）
WORKDIR /app

# 3. 复制依赖文件并安装（先复制requirements.txt，利用Docker缓存加速构建）
# 复制本地的requirements.txt到容器的/app目录下
COPY requirements.txt .


RUN python -m pip install -r requirements.txt -i https://mirrors.aliyun.com/pypi/simple/

# 4. 复制项目所有代码到容器的/app目录
COPY . .

# 5. 定义容器启动时执行的命令（运行你的主程序main.py）
ENTRYPOINT ["python", "main.py"]