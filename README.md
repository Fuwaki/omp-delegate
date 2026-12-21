# omp-delegate

让外部 Agent 或脚本把任务交给本机的 [oh-my-pi](https://github.com/can1357/oh-my-pi)（`omp`），再通过任务名继续协作。任务运行时可以纠偏、排队或回答子任务的问题；空闲后进程自动退出，下次发消息时恢复原会话。

如果你已经在 omp 里，只需要普通子任务，直接用内置 `task`。这个 skill 更适合跨进程调用、长期复用同一个工作目录，或需要独立模型的场景。它不会把外部进程注册为原生 `agent://` 子节点。

## 安装

需要支持 Unix socket、文件锁和后台进程的 POSIX 环境，Python 3.9+，以及已配置好聊天模型的 `omp`。脚本仅依赖 Python 标准库。开发时在 Linux 上用 omp 19.8.6 验证。`--worktree` 另需 Git 和至少一个已有提交。

```sh
mkdir -p "$HOME/.agents/skills"
git clone https://github.com/Fuwaki/omp-delegate.git "$HOME/.agents/skills/omp-delegate"
```

如果已经克隆过，进入安装目录执行 `git pull --ff-only` 即可。支持该技能目录的宿主可在新会话中发现 [SKILL.md](SKILL.md)。也可以不安装到技能目录，直接调用仓库里的 Python 脚本。

## 第一次委派

在要分析的项目目录执行。以下示例只启用读取和搜索工具，使用 omp 已配置的默认模型；如需指定模型，在 `spawn` 时加 `--model provider/model`，选择支持聊天的模型。

```sh
J="$HOME/.agents/skills/omp-delegate/scripts/omp_job.py"
python3 "$J" spawn --job Config --cwd "$PWD" --no-tools --tools read,grep,glob \
  '找出配置加载入口，列出文件路径和行号。不要修改文件。'
```

`spawn` 返回的是提交回执，例如 `{"job":"Config","turn":1,"status":"submitted","request":"p1"}`。调用方可以继续工作，不必保持终端连接。

```sh
# 修改当前任务的要求，或在空闲时发起新一轮
python3 "$J" send --job Config '重点看环境变量如何覆盖文件配置。'
# 等当前工作结束后再处理
python3 "$J" follow-up --job Config '再列出覆盖顺序对应的测试。'
# 仅在需要结果时等待；进度走 stderr，结果 JSON 走 stdout
python3 "$J" wait --job Config --stream
```

**按 `status` 判断结果，不要只看退出码。** `completed` 的 `text` 是答案；`question` 表示 Agent 在等你回答，两者退出码都是 0。收到问题后，用 `python3 "$J" reply --job Config '只看服务端。'` 回答，再次 `wait`。宿主支持后台完成通知时，可以在后台执行 `wait`，无需轮询。

## 生命周期与结果

| 命令 | 语义 |
| --- | --- |
| `list` / `status --job Config` | 列出任务，或查看某个任务的状态和进程是否在线 |
| `show --job Config --log 20` | 查看最近结果和进度日志 |
| `wait --job Config --turn 1` | 取指定轮次的结果；同轮的多条输入共享一次最终结果 |
| `wait --job Config --timeout 30` | 最多等待 30 秒；退出码 124 表示调用方超时，不会取消任务 |
| `abort --job Config` | 请求中断并撤回排队输入；等 `wait` 返回 `aborted` 后再复用，不回滚文件 |
| `park --job Config` | 空闲时释放进程，保留工作目录和会话 |
| `drop --job Config` | 永久删除任务和历史；在线任务需先停驻，工作树有改动时拒绝删除 |

默认空闲 **420 秒**后自动释放进程。`spawn --idle-timeout 0` 表示每轮结束就释放。下一次 `send` 按保存的会话 UUID 恢复。`spawn --timeout` 则限制每轮执行时间，默认 3600 秒，等待回答也计时。

## 其他用法

- **一次性询问**：`python3 scripts/omp_run.py --text --no-tools '解释一下 JSON Lines'`。需要严格结构化数据时，优先用 `omp -p --output-schema`。
- **带验收命令的批处理**：`python3 "$J" run --job Fix --cwd "$PWD" --worktree --check 'pytest -q tests/test_parser.py' --fix-rounds 1 -f task.md`。按项目替换检查命令。`run` 是阻塞模式，不提供运行中 IPC；其 `send` 在上一次执行结束后续接。
- **自行接入 RPC**：参见 [协议说明](references/rpc-protocol.md) 和 [串行客户端示例](scripts/omp_rpc.py)。外部 Agent 的完整调用约定见 [SKILL.md](SKILL.md)。

## 工作目录与隐私

不加 `--worktree` 时，Agent 直接在指定目录工作。加上后从已提交的 `HEAD` 建立 `omp/<任务名>` 分支，不复制未提交改动。默认不会自动提交。清理前请在返回的 `workdir` 检查并保存改动，包括未跟踪文件；仅合并分支不会带走未提交内容。`drop --keep-branch` 可保留已提交但未合并的分支。

工作树不是安全沙箱。`--check` 由宿主 shell 执行，只使用可信命令。调用会消耗本机配置的模型额度。会话、提示、日志和结果默认保存在 `~/.cache/omp-jobs/`，可用 `OMP_JOBS` 覆盖。不同调用需使用同一目录，建议放在仓库之外并限制访问。

## 测试

在本仓库根目录运行。测试使用临时目录和本地协议测试进程，不调用模型。

```sh
python3 -B -m unittest discover -s tests -v
```

## 许可证

[MIT License](LICENSE) © 2026 Fuwaki
