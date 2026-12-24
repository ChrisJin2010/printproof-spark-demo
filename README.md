# 套准 Printproof

客户确认了 R4 版海报，印量 600 份。印前人员拿到的文件也叫 Market-R4.pdf。打开核定稿和待印稿，才发现**场地入口从东门变成了西门，箭头也反了**。

这是一个给印刷店交班用的本地工具。它把“客户是否明确同意印”“排单规格是否吻合”“待印文件是否与核定样稿一致”拆开检查。最终签样留给人，程序没有连接打印机。全部留言、排单和海报均为本次演示虚构。

[下载完整作品包 Printproof.zip](https://github.com/ChrisJin2010/printproof-spark-demo/raw/refs/heads/main/Printproof.zip) · [在线阅读代码](Source.md) · [查看原始模型输出和回执](Results.json)

[单独下载工单页](https://github.com/ChrisJin2010/printproof-spark-demo/raw/refs/heads/main/Queue.html) · [单独下载印稿比对页](https://github.com/ChrisJin2010/printproof-spark-demo/raw/refs/heads/main/Compare.html)

## 一分钟复核

解压作品包后直接打开 **artwork/compare.html** 看两份海报。打开 **demo/review.html**，搜索 4119，点“运行凭证”查看原始输出。再搜索 4109，检查一句话里先同意又撤回的例子。页面在本地运行，复核勾选只保留到刷新为止，可以导出 JSON。用 Python 3.12 运行 `python -B audit.py` 可以离线检查已保存的六组输出，无需安装模型。

## 1　先看排单，再找客户实际说了什么

P-4119 的客户同意开印。客服收到的留言包含唯一的 R4 和 600 份，与当前排单一致。右侧显示的是“待签样”，仍需要检查交给机台的真实文件。

![工单 P-4119 与确认留言](07-order.png)

## 2　查看本地模型的输入和输出

Spark-X2.6-1.7B 只读一条留言。输出 A 表示同意整批开印，H 表示叫停或只要打样，Q 表示尚未确认。P-4119 的原始输出是 A。模型看不到排单规格、评分答案或 PDF。逐条原文、参数、回复和计时见 `demo/spark.json`。

![模型输出和运行记录](08-model.png)

## 3　同名文件还要核对画面

SparkACEHarness 的 StructuredSkillExecutor 先生成排单核对记录，再通过第二个比较操作读取 P-4119 对应的核定稿和候印稿。它检查文件摘要，按 144 dpi 渲染单页 PDF，统计任一 RGB 通道发生变化的位置。红框取自变化像素的外接矩形。请核对下图底部的 EAST、WEST 和箭头。

![同名 PDF 的实际差异](06-file.png)

| 对照 | 变动像素 | 去向 | 可打开的页面 |
| --- | ---: | --- | --- |
| 原文件与自身 | 0 | 等人工签样 | same/compare.html |
| 只更新 PDF 元数据 | 0 | 字节不同，转人工核实 | meta/compare.html |
| 同名改动入口文字及箭头 | 6,686 | 拦截，退回核对 | artwork/compare.html |

同一画面可能包含不同的专色、裁切或隐藏设置。渲染对比无法替代印厂的专业印前检查。不同渲染版本的像素数量也可能有差异。对比只处理可信的本地单页样稿。

## 一次真实失败和修复

P-4109 的客户先确认，随后写“入口标反了，先停”。模型返回 A，版号和数量都对。第一轮把它放进了待签样队列。

![修复前仍在等待签样](01-before.png)

第二轮直接重放同一份 Spark 输出。增加末尾明确撤回指令检查以后，这一单被拦下。模型输出仍为 A，变化来自交付规则。初版规则见 `evidence/initial_rule.py`，新规则见 `contract/reconcile.py`。可以比较 `run01/spark.json` 与 `demo/spark.json` 的摘要。

![重放原记录后，末尾叫停指令生效](02-after.png)

## 实测范围和局限

预设工单只在明确同意、唯一版号和唯一印量均相符时才可进入人工签样。撤回优先，询价、缺项和冲突要复核。下面的计数仅评价这一步分流，PDF 检查单独评估。每张工单只比较一个去向。模型单独判断时把 A、H、Q 分别映射为待签样、叫停和待核实。

| 虚构样本 | 模型意图命中 | 仅按模型分流 | 最终分流命中 | 不该进入签样却进入的张数 |
| --- | ---: | ---: | ---: | ---: |
| 24 张开发样例 | 23/24 | 18/24 | 24/24 | 6 → 0 |
| 12 张追加样例 | 10/12 | 7/12 | 11/12 | 3 → 0 |

首批用于发现问题及改规则。第二批在首次错误暴露后另行编写并预先标注，模型未读评分文件。两批均由同一开发流程设计，并非独立真实客户数据。每批本地请求耗时分别为 11.545 和 6.413 秒，从首次请求到末次响应计时，不含模型加载和后续制表。没有测量人工节省时间。

P-4206 的“我没说现在可以印”仍被分到待核实，演示标注为叫停。两类都会挡住签样，但交班人员对紧急程度的判断可能不同。工具只看一条最新留言，不能推断被省略的历史对话，也不能自行判定哪一个 PDF 是客户正式核定的版本。

![保留的失败案例](05-limit.png)

## 技术和复现

- 测试设备为 Windows 10 x64、AMD Ryzen 7 8845H、约 12.8 GiB 可用物理内存总量。Node.js 24.15.0，Python 3.12.9，Git 2.54。模型推理仅用两条 CPU 线程、单槽、上下文 1024、温度 0、种子 42、单字母语法约束。计时结果随硬件而变。
- [SparkACEHarness](https://github.com/XHToken/spark-ace-harness/tree/45b8d5fa06f744e035667becd115bef1b1b212e1) 固定提交 45b8d5fa06f744e035667becd115bef1b1b212e1。直接调用其 LlamaRuntime 校验和管理本地推理，StructuredSkillExecutor 负责操作参数验证、读写范围、运行前后输入快照和输出回执。deliverableProblem 检查 CSV，额外校验 HTML 与 JSON 以及工单顺序。回执只保留文件名和摘要。
- 权重首次来自 [XHToken/Spark-X2.6-1.7B-GGUF](https://huggingface.co/XHToken/Spark-X2.6-1.7B-GGUF/tree/547ea7e236a6021ff027eab8e393f1bc38b6de81)，revision 为 547ea7e236a6021ff027eab8e393f1bc38b6de81，文件 Spark-X2.6-1.7B-Q4_K_M.gguf。Spark 只在本机 127.0.0.1 上推理，程序完成后立即停止服务。下载脚本校验官方仓库中固定的文件摘要。
- 作品包内含三个自制 PDF，无需重新生成。可选 `python make_posters.py` 使用 ReportLab 和 PyMuPDF 重制，建议另开测试副本，以免覆盖留存的核定稿。图像检查采用 PyMuPDF 和 Pillow。

在 Windows PowerShell 中进入解压目录，准备 Git、Python 3.12 和 Node.js 24.11 或更高版本。只看演示不用安装。首次配置会联网下载源码和免费运行库。模型另需 **1,768,720,512 字节**，请在确认磁盘、网络和内存可用后执行带 GetWeights 的命令。模型与第三方二进制不包含在作品包中。

```powershell
python -B audit.py
python -B verify.py
.\setup.ps1 -GetWeights
node infer.mjs local-run examples/orders.json
node deliver.mjs local-run
python -B verify.py local-run
python -B challenge_checks.py local-run
node proof.mjs local-run P-4119 output/pdf/approved/Market-R4.pdf output/pdf/replaced/Market-R4.pdf local-proof
node infer.mjs local-test examples/challenge.json
node deliver.mjs local-test
python -B verify.py local-test
```

每轮使用新输出目录。只试验核对规则时，可把 demo/orders.json 和 demo/spark.json 复制到一个新目录再执行 node deliver.mjs 加目录名，无需重复推理。参数准备和执行依赖安装好的 Harness 与项目 Python 虚拟环境。自定义数据请沿用 examples/orders.json 的字段，以 P- 加 4 到 8 位数字作为唯一工单号。只使用有权处理的脱敏订单。原始留言会保存在本地结果里。

## 贡献及数据

本次个人参赛由参赛者确定参赛目标、资源和公开范围。Codex 辅助选题、构造虚构样例与参考标注、编写代码、绘制矢量海报、执行本地测试、复核截图和整理说明。文中对照是程序测试及 AI 辅助复核，未开展印厂客户验证。运行时只使用本地 Spark 判读留言。工程直接引用上游运行库，依赖与模型授权遵循各自发布页，未重新分发权重。
