---
title: pyspark
---

# Shell 脚本 pyspark { #pyspark-shell-script }

shell 脚本 `pyspark` 运行 [spark-submit](spark-submit/index.md)，第一个参数是应用程序资源 [pyspark-shell-main](#pyspark-shell-main)，后面跟着选项 `--name "PySparkShell"`（以及指定的其他命令行参数）。

## pyspark/shell.py { #pyspark-shell }

!!! note "pyspark/shell.py"
    关于 `pyspark/shell.py` 的更多内容，请参阅 [The Internals of PySpark]({{ book.pyspark }}/pyspark/shell/)。

模块 `pyspark/shell.py` 作为 [PYTHONSTARTUP](#PYTHONSTARTUP) 脚本启动。

## 环境变量 { #environment-variables }

脚本 `pyspark` 导出以下环境变量：

* [OLD_PYTHONSTARTUP](#OLD_PYTHONSTARTUP)
* `PYSPARK_DRIVER_PYTHON`
* `PYSPARK_DRIVER_PYTHON_OPTS`
* [PYSPARK_PYTHON](#PYSPARK_PYTHON)
* `PYTHONPATH`
* [PYTHONSTARTUP](#PYTHONSTARTUP)

### OLD_PYTHONSTARTUP { #OLD_PYTHONSTARTUP }

`pyspark` 把环境变量 `OLD_PYTHONSTARTUP` 定义为 [PYTHONSTARTUP](#PYTHONSTARTUP) 的初始值（即被重新定义之前的值）。

`OLD_PYTHONSTARTUP` 的用意是把 Python 启动脚本的执行推迟到 [pyspark/shell.py](#PYTHONSTARTUP) 完成之后。

### PYSPARK_PYTHON { #PYSPARK_PYTHON }

环境变量 `PYSPARK_PYTHON` 可用于指定运行 PySpark 脚本的 Python 可执行文件。

??? note "The Internals of PySpark"
    关于 PySpark 的更多内容，请参阅 [The Internals of PySpark]({{ book.pyspark }})。

调用 `SparkSubmitCommandBuilder` 的 [buildPySparkShellCommand](spark-submit/SparkSubmitCommandBuilder.md#buildPySparkShellCommand) 时，`PYSPARK_PYTHON` 可能被 [PYSPARK_DRIVER_PYTHON](#PYSPARK_DRIVER_PYTHON) 和配置属性覆盖。

调用 `SparkSubmitCommandBuilder` 的 [buildPySparkShellCommand](spark-submit/SparkSubmitCommandBuilder.md#buildPySparkShellCommand) 时，如果定义了配置属性 `spark.pyspark.python`，它会覆盖 `PYSPARK_PYTHON`。

### PYTHONSTARTUP { #PYTHONSTARTUP }

摘自 [Python 文档](https://docs.python.org/3/using/cmdline.html)：

> **PYTHONSTARTUP**
>
> If this is the name of a readable file, the Python commands in that file are executed before the first prompt is displayed in interactive mode.
> The file is executed in the same namespace where interactive commands are executed so that objects defined or imported in it can be used without qualification in the interactive session.
> You can also change the prompts `sys.ps1` and `sys.ps2` and the hook `sys.__interactivehook__` in this file.
>
> （如果这是一个可读文件的名称，那么在交互模式下显示第一个提示符之前，会执行该文件中的 Python 命令。该文件与交互命令在同一命名空间中执行，因此其中定义或导入的对象可以在交互会话中直接使用，无需限定。你也可以在这个文件中修改提示符 `sys.ps1` 和 `sys.ps2` 以及钩子 `sys.__interactivehook__`。）

`pyspark`（重新）把环境变量 `PYTHONSTARTUP` 定义为模块 [pyspark/shell.py](#pyspark-shell)：

```text
${SPARK_HOME}/python/pyspark/shell.py
```

!!! note "OLD_PYTHONSTARTUP"
    环境变量 `PYTHONSTARTUP` 的初始值保存在 [OLD_PYTHONSTARTUP](#OLD_PYTHONSTARTUP) 中。
