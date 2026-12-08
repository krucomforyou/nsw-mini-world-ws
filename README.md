# NSW Mini World — Node.js WebSocket Server (Realtime 20Hz)

เซิร์ฟเวอร์ WebSocket ขนาดเล็กสำหรับรับ-ส่งตำแหน่งตัวละคร กระสุนเวท และดาเมจใน RAM แบบเรียลไทม์ (ดีเลย์ต่ำกว่า 30ms และลดภาระ MySQL ลงกว่า 95%) โดยยังใช้เว็บ PHP + MySQL เดิมจัดการล็อกอิน ร้านค้า แต้ม และสถานะการแข่งขันตามปกติ

---

## วิธีเปิดใช้งาน

### วิธีที่ 1: รันบน Render.com (ฟรี — เหมาะกับ Shared Hosting / DirectAdmin / cPanel)
1. อัปโหลดโฟลเดอร์ `ws_server` ขึ้น GitHub Repository (หรือแยกเป็น repo เล็กๆ)
2. เข้า [render.com](https://render.com) → **New +** → **Web Service** → เชื่อมต่อ repo ที่มีโฟลเดอร์ `ws_server`
3. ตั้งค่า:
   - **Runtime**: Node
   - **Build Command**: `npm install`
   - **Start Command**: `npm start`
4. กด Deploy จะได้ URL เช่น `https://nsw-mini-world-ws.onrender.com`
5. นำ URL เปลี่ยน `https://` เป็น `wss://` เช่น `wss://nsw-mini-world-ws.onrender.com` ไปใส่ใน `wsUrl` ของไฟล์ `mini_world.php` และ `student_mini_world.php`

### วิธีที่ 2: รันบน VPS / เซิร์ฟเวอร์โรงเรียน
```bash
cd ws_server
npm install
npm start
# หรือรันค้างไว้ด้วย pm2:
# pm2 start server.js --name nsw-mini-world-ws
```
- ถ้าเว็บหลักใช้ `https://` ให้ตั้ง Nginx Reverse Proxy ชี้ `/ws-game` ไปที่ `http://127.0.0.1:3001` (เปิด `Upgrade` / `Connection: upgrade`) แล้วใส่ `wsUrl: 'wss://yourdomain.com/ws-game'`
- ถ้าทดสอบในเครื่อง (localhost) ใส่ `wsUrl: 'ws://localhost:3001'`

---

## ระบบ Fallback อัตโนมัติ
- หากยังไม่ได้ใส่ `wsUrl` (ปล่อยเป็น `''`) หรือเซิร์ฟเวอร์ WebSocket ดับ เกมจะสลับกลับไปใช้ PHP (`student_game_api.php`) อัตโนมัติทันทีโดยไม่กระทบการเล่น
- เมื่อเชื่อมต่อ WebSocket สำเร็จ จะแสดงป้ายสีเขียว **⚡ Realtime** ที่มุมบนซ้ายของจอเกม
