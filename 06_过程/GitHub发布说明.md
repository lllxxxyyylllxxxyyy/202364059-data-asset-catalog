# GitHub发布说明

本包未替你登录或发布仓库。请本人按以下步骤操作，确保仓库可公开访问且能正常运行。

1. 登录GitHub，点击 New repository；
2. 仓库名建议：`data-quality-inspector-202364059`；
3. 选择 Public，勾选 Add a README；
4. 在本交付目录执行：

```bash
git init
git add .
git commit -m "Complete data quality inspector"
git branch -M main
git remote add origin https://github.com/你的用户名/data-quality-inspector-202364059.git
git push -u origin main
```

5. 发布后务必用无登录窗口打开仓库，确认README和src目录可见；
6. 在README首页补充：Python版本、安装依赖命令、运行命令、结果截图；
7. 提交作业时填写仓库首页链接，并把本压缩包一并提交。

注意：不要上传密钥、Token或个人隐私文件；本包数据为课程模拟脱敏数据。
