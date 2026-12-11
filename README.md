<!-- LIANGSHUYUAN:BADGE:START -->
<div align="center">

[![量枢院](https://img.shields.io/static/v1?label=%E9%87%8F%E6%9E%A2%E9%99%A2&message=Quant+Pivot+Academy&color=0f172a&style=for-the-badge)](https://lsy.quant789.com/)
[![期次](https://img.shields.io/static/v1?label=%E6%9C%9F%E6%AC%A1&message=%E9%87%8F%E6%9E%A2%E9%99%A2%E4%B8%89%E6%9C%9F&color=0e6ba8&style=for-the-badge)](https://github.com/quantskills/LiangShuYuan)
[![成员](https://img.shields.io/static/v1?label=%E9%87%8F%E6%9E%A2%E9%99%A2%E6%88%90%E5%91%98&message=Roland&color=d97706&style=for-the-badge)](https://lsy.quant789.com/honors)

**🏛️ 量枢院（Quant Pivot Academy）共创成果** · **量枢院三期（2026年8月）** · 编号 `TS-LSY03-023` · 作者：**Roland**

量枢院是 PandaAI 生态中的 AI 量化研究共建社区 · [🏛️ 量枢院官网](https://lsy.quant789.com/) · [🏆 公开荣誉榜](https://lsy.quant789.com/honors) · [📚 全部往期成果](https://github.com/quantskills/LiangShuYuan) · [🌐 三平台策略展厅](https://quantskills.github.io/LiangShuYuan/)

</div>

---
<!-- LIANGSHUYUAN:BADGE:END -->

# 研究 DAG 与增量缓存

用于组织研究数据处理 DAG，并缓存可复用的中间结果。比如先运行离线示例，观察节点依赖、日期变化和缓存命中如何影响一次研究任务。

核心功能：

- 根据节点依赖构建可追踪的研究 DAG。
- 按输入日期、版本和结果变化复用或失效缓存。
- 记录运行结果，支持重复运行、修复和报告变更。
- 提供 PandaAI 只读验证入口、离线 demo、证据和测试。

默认 demo 使用离线输入；`evidence/live/` 保存的是已完成的两日 PandaAI 小样本验证。需要真实接入时，请使用包外 `.env` 提供凭证，不要把凭证复制进提交包。HTTPS 部署请使用服务商确认的 HTTPS 或安全内网网关。
真实接入入口和字段约定见 API 说明，离线 demo 不需要凭证。

## 快速开始

安装 Python 3.11，在本文件所在目录打开 PowerShell：

```powershell
python -m venv .venv
$py = '.\.venv\Scripts\python.exe'
& $py -m pip install -r requirements.delivery.txt
& $py research_dag_cache\scripts\build.py
& $py demo\dag_delivery.py --output artifacts\dag-delivery
```

测试：

```powershell
& $py -m pytest -q tests research_dag_cache\scripts
```

结果在 `artifacts/dag-delivery/`、`evidence/dag/` 和 `evidence/live/`；验证记录见 `verification.json`，测试输出见 `test.log`。演示视频：[demo.mp4](research_dag_cache/demo.mp4)。

使用说明：[SKILL.md](research_dag_cache/SKILL.md)；API 说明：[api_guide.md](research_dag_cache/references/api_guide.md)。

提交包中的 `common/` 提供共享依赖，和 Skill、demo、测试及 evidence 一起使用。
