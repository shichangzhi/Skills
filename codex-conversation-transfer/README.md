# Codex Conversation Transfer

在 Codex 应用实例之间迁移本地会话和项目。导入后保留原 session ID，活跃会话和归档会话都可以迁移。

## 安装

在 Codex 桌面客户端的会话输入框中发送下面这条消息。

```text
用 $skill-installer 安装这个 skill https://github.com/shichangzhi/Skills/tree/develop/codex-conversation-transfer
```

多个codex应用实例共享技能目录时，安装一次即可。导出和导入各自使用发送消息时所在的 Codex 应用实例。

## 导出

在 Codex 桌面客户端的会话输入框中发送下表中对应的一条消息。导出完成后，Codex 会在会话中返回 ZIP 文件链接。

| 执行的命令 | 在哪里发送命令 | 导出后的文件名 |
| --- | --- | --- |
| `$codex-conversation-transfer 导出当前对话` | 在要导出的会话中发送。 | `projectName-sessionName-yyyy-MM-dd_HH-mm-ss.zip` |
| `$codex-conversation-transfer 导出项目 项目名` | 在项目所在codex实例的任意会话发送。 | `projectName-yyyy-MM-dd_HH-mm-ss.zip` |
| `$codex-conversation-transfer 导出全部` | 在要导出的codex实例的任意会话发送。 | `all-yyyy-MM-dd_HH-mm-ss.zip` |

默认保存在 Downloads。哪些没有项目的会话，导出后的文件名以 `projectless-` 开头。`导出全部` 包含没有会话的项目和不归属任何项目的会话。

备份 ZIP 可能包含对话中的隐私信息，请保存在本地。

## 导入

在目标实例的会话输入框中发送 `$codex-conversation-transfer导入`。系统会自动弹出文件选择窗口，选择要导入的zip文件即可。也可以在会话输入框中附加 ZIP 或提供绝对路径。无论使用哪种导出方式导出，导入方式是一样的。

- **同一个codex应用实例**。可以导出后立即就地导入。已有的会话会按 session ID 进入冲突处理。
- **同一台机器的不同codex应用实例**。在一个实例里导出，切到另一个实例后选择导出的文件进行导入。
- **不同机器**。在原机器上导出 ZIP，在新机器上用 Codex 打开该文件。项目所在路径发生变化时，可以先告诉 Codex 原目录和新目录，再预览导入。

- 如果目标机器缺少项目目录，可选择创建空目录后继续，或取消并在准备好目录后重新导入。
- 如果目标已有同 session ID 的会话，可对全部冲突统一保留、覆盖或合并，也可逐个选择。合并按问答时间排序，相同的完整问答保留一次，同问不同答分别保留。
- 导入结果沿用原 session ID。如果准备导入时本机历史又有了变化，技能会停止这次变更，请重新预览后重试。

### ⚠️ 导入完成后，需退出并重启执行导入的 Codex 应用实例

重启后，查看导入的项目和会话。

工作区内容、外部附件、云端独有会话和账户凭据不随 ZIP 迁移。更多说明见[兼容性与恢复](references/compatibility.md)。
