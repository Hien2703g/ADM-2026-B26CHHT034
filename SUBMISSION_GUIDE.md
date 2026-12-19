# Nộp bài ADM — V2
Một repo riêng cho cả 4 Lab; tạo repo trống trên GitHub, chọn private nếu cần. Cấp quyền đọc cho giảng viên. Không đưa token/dữ liệu cá nhân lên repo. Kiểm tra giấy phép dữ liệu trước khi push.

```bash
git init
git add .
git status
git commit -m "Lab 01: setup and evidence"
git branch -M main
git remote add origin https://github.com/<username>/<repo>.git
git push -u origin main
git tag lab01
git push origin lab01
git rev-parse HEAD
```
Thay URL bằng URL thật; các Lab tiếp theo dùng git add, commit, push, tag lab02/lab03/lab04; tag final khi nộp cuối kỳ. Không ghi đè tag đã nộp; nếu sửa sau hạn dùng tag mới và thông báo.

Lưu bản sao JSON, ảnh, biểu đồ và PDF trong reports/labN/. README ghi lệnh, phiên bản, input, nguồn, kết quả, giới hạn. Không commit thư mục sinh tự động lớn. Nếu dùng dữ liệu không có quyền phân phối, bỏ khỏi Git và chỉ ghi link/generator.
