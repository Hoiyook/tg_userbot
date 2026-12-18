package local.nagram.shell

import android.content.Context
import android.widget.Toast
import androidx.compose.foundation.ExperimentalFoundationApi
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.combinedClickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.ExperimentalLayoutApi
import androidx.compose.foundation.layout.FlowRow
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale

/**
 * TG记录后台扫描与投递（2026-12-18）。
 *
 * 本地暂存 tg 链接+参数（不依赖 userbot 在线），app 每 15 秒扫描逐条调
 * POST /api/tg_record：只有 userbot 真正受理（路由完成且非主客户端断连
 * 导致的拉帖失败）才转 DONE；瞬时失败留在 PENDING 缓慢退避重试，确定性
 * 失败（无链接/帖子不存在）转 FAILED 停止自动重试（可手动重试/删除）。
 */
object TgRecords {
    const val SCAN_INTERVAL_MS = 15_000L
    private const val MAX_BACKOFF_MS = 60_000L
    private val lock = Any()

    /** 第 n 次失败后的重试间隔：5s → 10s → 20s → 40s → 60s 封顶。 */
    fun retryDelayMs(attempts: Int): Long {
        if (attempts <= 0) return 0L
        val shift = minOf(attempts - 1, 4)
        return minOf(MAX_BACKOFF_MS, 5_000L shl shift)
    }

    /** 把参数标签追加到消息末尾（纯函数）：已包含则不重复追加。 */
    fun appendParam(text: String, param: String): String {
        val p = param.trim()
        if (p.isEmpty()) return text
        val cur = text.trimEnd()
        if (cur.isEmpty()) return p
        if (cur == p || cur.endsWith(" $p") || cur.contains(" $p ")) return cur
        return "$cur $p"
    }

    /** 扫描待发送记录并逐条投递。返回是否有记录状态变化（供 UI 刷新）。
     *  IO 线程调用；并发调用由 lock 串行化。 */
    fun flush(ctx: Context): Boolean {
        synchronized(lock) {
            var changed = false
            if (!Prefs.httpConfigured(ctx)) return false
            val now = System.currentTimeMillis()
            val list = Prefs.tgRecordsAll(ctx)
                .filter { it.status == TgRecord.STATUS_PENDING }
                .sortedBy { it.createdAt }
            for (rec in list) {
                if (rec.attempts > 0 &&
                    now - rec.lastAttemptAt < retryDelayMs(rec.attempts)) {
                    continue
                }
                // 先落尝试时间再发：发送中途进程被杀也不会下一轮立刻重打
                Prefs.tgRecordUpdate(ctx, rec.id) {
                    it.copy(attempts = it.attempts + 1,
                        lastAttemptAt = System.currentTimeMillis())
                }
                changed = true
                val r = Api.sendTgRecord(ctx, rec.text, rec.id)
                when {
                    r.ok -> Prefs.tgRecordUpdate(ctx, rec.id) {
                        it.copy(status = TgRecord.STATUS_DONE,
                            doneAt = System.currentTimeMillis(),
                            lastError = "", lastMessage = r.message)
                    }
                    r.permanent -> Prefs.tgRecordUpdate(ctx, rec.id) {
                        it.copy(status = TgRecord.STATUS_FAILED,
                            lastError = r.message)
                    }
                    else -> {
                        Prefs.tgRecordUpdate(ctx, rec.id) {
                            it.copy(lastError = r.message)
                        }
                        // 服务器整个不可达：后面的也一样失败，留到下轮
                        if (r.networkDown) break
                    }
                }
            }
            return changed
        }
    }
}

private fun fmtTgTime(ms: Long): String =
    SimpleDateFormat("MM-dd HH:mm", Locale.getDefault()).format(Date(ms))

@OptIn(ExperimentalLayoutApi::class)
@Composable
fun TgRecordsScreen(version: Int, onChanged: () -> Unit) {
    val ctx = LocalContext.current
    var text by rememberSaveable { mutableStateOf("") }
    var paramInput by rememberSaveable { mutableStateOf("") }
    var note by remember { mutableStateOf("") }
    var pendingParamDelete by remember { mutableStateOf<String?>(null) }
    var params by remember(version) { mutableStateOf(Prefs.tgParams(ctx)) }
    var records by remember(version) { mutableStateOf(Prefs.tgRecordsAll(ctx)) }
    val pending = records.filter { it.status == TgRecord.STATUS_PENDING }
        .sortedBy { it.createdAt }
    val failed = records.filter { it.status == TgRecord.STATUS_FAILED }
        .sortedByDescending { it.createdAt }
    val done = records.filter { it.status == TgRecord.STATUS_DONE }
        .sortedByDescending { it.doneAt }

    fun reload() {
        params = Prefs.tgParams(ctx)
        records = Prefs.tgRecordsAll(ctx)
    }

    Column(
        Modifier.fillMaxSize().background(BgApp).padding(16.dp)
    ) {
        Text("📝 TG记录", color = InkStrong, fontSize = 22.sp,
            fontWeight = FontWeight.Bold)
        Text(
            "复制 tg 链接到输入框，点下方参数追加到链接末尾，再点「暂存」。\n" +
                "app 后台每 15 秒逐条发给 userbot——收到受理确认才算完成。",
            color = InkMut, fontSize = 12.sp, lineHeight = 17.sp,
        )
        Spacer(Modifier.height(8.dp))

        LazyColumn(
            Modifier.weight(1f),
            verticalArrangement = Arrangement.spacedBy(8.dp),
        ) {
            // ── 输入 + 暂存 ─────────────────────────────────────────
            item {
                Card(
                    Modifier.fillMaxWidth()
                        .border(1.dp, Hairline, RoundedCornerShape(16.dp)),
                    shape = RoundedCornerShape(16.dp),
                    colors = CardDefaults.cardColors(containerColor = CardWhite),
                    elevation = CardDefaults.cardElevation(defaultElevation = 0.dp),
                ) {
                    Column(Modifier.padding(12.dp)) {
                        OutlinedTextField(
                            value = text,
                            onValueChange = { text = it },
                            placeholder = { Text("输入消息内容", color = InkMut) },
                            modifier = Modifier.fillMaxWidth(),
                            minLines = 3,
                            maxLines = 6,
                            shape = RoundedCornerShape(12.dp),
                        )
                        Row(
                            Modifier.fillMaxWidth().padding(top = 6.dp),
                            verticalAlignment = Alignment.CenterVertically,
                        ) {
                            Text(
                                note,
                                color = InkMut, fontSize = 12.sp,
                                modifier = Modifier.weight(1f),
                            )
                            Button(
                                onClick = {
                                    val t = text.trim()
                                    if (t.isEmpty()) return@Button
                                    val rec = Prefs.tgRecordAdd(
                                        ctx, t, Api.newRequestId())
                                    if (rec != null) {
                                        text = ""
                                        note = "✅ 已暂存，后台自动发送"
                                        reload()
                                        onChanged()
                                        Toast.makeText(
                                            ctx, "📥 已暂存，等待后台发送",
                                            Toast.LENGTH_SHORT).show()
                                    } else {
                                        note = "❌ 暂存失败（内容为空）"
                                    }
                                },
                                enabled = text.isNotBlank(),
                                shape = RoundedCornerShape(50),
                            ) { Text("暂存") }
                        }
                    }
                }
            }

            // ── 参数管理 ────────────────────────────────────────────
            item {
                Card(
                    Modifier.fillMaxWidth()
                        .border(1.dp, Hairline, RoundedCornerShape(16.dp)),
                    shape = RoundedCornerShape(16.dp),
                    colors = CardDefaults.cardColors(containerColor = CardWhite),
                    elevation = CardDefaults.cardElevation(defaultElevation = 0.dp),
                ) {
                    Column(Modifier.padding(12.dp)) {
                        Text("参数管理", color = InkStrong, fontSize = 15.sp,
                            fontWeight = FontWeight.SemiBold)
                        Spacer(Modifier.height(6.dp))
                        Row(verticalAlignment = Alignment.CenterVertically) {
                            OutlinedTextField(
                                value = paramInput,
                                onValueChange = { paramInput = it },
                                placeholder = {
                                    Text("输入参数，如 /目录、-e jpg png、#标注",
                                        color = InkMut, fontSize = 12.sp)
                                },
                                singleLine = true,
                                modifier = Modifier.weight(1f),
                                shape = RoundedCornerShape(12.dp),
                            )
                            Spacer(Modifier.width(4.dp))
                            TextButton(
                                onClick = {
                                    if (Prefs.tgParamAdd(ctx, paramInput)) {
                                        paramInput = ""
                                        reload()
                                    }
                                },
                                enabled = paramInput.isNotBlank(),
                            ) { Text("＋ 添加") }
                        }
                        if (params.isEmpty()) {
                            Spacer(Modifier.height(4.dp))
                            Text(
                                "还没有参数——添加后会出现在这里，点一下即可追加到链接末尾",
                                color = InkMut, fontSize = 12.sp,
                            )
                        } else {
                            Spacer(Modifier.height(8.dp))
                            FlowRow(
                                horizontalArrangement =
                                    Arrangement.spacedBy(8.dp),
                                verticalArrangement =
                                    Arrangement.spacedBy(8.dp),
                            ) {
                                for (p in params) {
                                    TgParamChip(
                                        label = p,
                                        onClick = {
                                            text = TgRecords.appendParam(text, p)
                                            note = "＋ 已追加：$p"
                                        },
                                        onLongClick = { pendingParamDelete = p },
                                    )
                                }
                            }
                            Spacer(Modifier.height(6.dp))
                            Text("点击标签追加到消息末尾 · 长按删除",
                                color = InkMut, fontSize = 11.sp)
                        }
                    }
                }
            }

            // ── 记录列表标题 ────────────────────────────────────────
            item {
                Row(
                    Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically,
                ) {
                    Column(Modifier.weight(1f)) {
                        Text("暂存记录", color = InkStrong, fontSize = 16.sp,
                            fontWeight = FontWeight.Bold)
                        Text(
                            "待发送 ${pending.size} · 已完成 ${done.size}" +
                                (if (failed.isNotEmpty())
                                    " · 失败 ${failed.size}" else ""),
                            color = InkMut, fontSize = 12.sp,
                        )
                    }
                    TextButton(onClick = { onChanged() }) {
                        Text("🔄 立即扫描")
                    }
                }
            }

            if (!Prefs.httpConfigured(ctx)) {
                item {
                    Card(
                        Modifier.fillMaxWidth()
                            .border(1.dp, Color(0xFFFDE68A),
                                RoundedCornerShape(12.dp)),
                        shape = RoundedCornerShape(12.dp),
                        colors = CardDefaults.cardColors(
                            containerColor = Color(0xFFFEF3C7)),
                        elevation = CardDefaults.cardElevation(
                            defaultElevation = 0.dp),
                    ) {
                        Text(
                            "⚠️ 未配置「服务器直连」地址——TG记录需要 HTTP 直连" +
                                "才能投递给 userbot。请点面板右侧 ⚙ 到配置页填写。",
                            color = Color(0xFFB45309), fontSize = 12.sp,
                            modifier = Modifier.padding(10.dp),
                        )
                    }
                }
            }

            if (records.isEmpty()) {
                item {
                    Text(
                        "还没有暂存记录——复制 tg 链接、加参数、点「暂存」试试",
                        color = InkMut, fontSize = 13.sp,
                        modifier = Modifier.padding(vertical = 12.dp),
                    )
                }
            }

            if (pending.isNotEmpty()) {
                item {
                    Text("⏳ 待发送（${pending.size}）",
                        color = Color(0xFFB45309), fontSize = 13.sp,
                        fontWeight = FontWeight.Bold)
                }
                items(pending, key = { it.id }) { rec ->
                    TgRecordRow(rec, onChanged)
                }
            }
            if (failed.isNotEmpty()) {
                item {
                    Text("❌ 失败（${failed.size}）",
                        color = Danger, fontSize = 13.sp,
                        fontWeight = FontWeight.Bold)
                }
                items(failed, key = { it.id }) { rec ->
                    TgRecordRow(rec, onChanged)
                }
            }
            if (done.isNotEmpty()) {
                item {
                    Text("✅ 已完成（${done.size}）",
                        color = Color(0xFF16A34A), fontSize = 13.sp,
                        fontWeight = FontWeight.Bold)
                }
                items(done, key = { it.id }) { rec ->
                    TgRecordRow(rec, onChanged)
                }
            }
        }
    }

    pendingParamDelete?.let { p ->
        AlertDialog(
            onDismissRequest = { pendingParamDelete = null },
            title = { Text("删除参数") },
            text = { Text("从参数列表移除「$p」？已暂存的消息不受影响。") },
            confirmButton = {
                Button(onClick = {
                    Prefs.tgParamRemove(ctx, p)
                    pendingParamDelete = null
                    reload()
                }) { Text("删除") }
            },
            dismissButton = {
                OutlinedButton(onClick = { pendingParamDelete = null }) {
                    Text("取消")
                }
            },
        )
    }
}

@OptIn(ExperimentalFoundationApi::class)
@Composable
private fun TgParamChip(label: String, onClick: () -> Unit,
                        onLongClick: () -> Unit) {
    Box(
        Modifier
            .background(Color(0xFFEEF2F7), RoundedCornerShape(50))
            .combinedClickable(onClick = onClick, onLongClick = onLongClick)
            .padding(horizontal = 14.dp, vertical = 8.dp)
    ) {
        Text(label, color = InkStrong, fontSize = 13.sp)
    }
}

@Composable
private fun TgRecordRow(rec: TgRecord, onChanged: () -> Unit) {
    val ctx = LocalContext.current
    val statusColor = when (rec.status) {
        TgRecord.STATUS_DONE -> Color(0xFF16A34A)
        TgRecord.STATUS_FAILED -> Danger
        else -> Color(0xFFB45309)
    }
    Card(
        Modifier.fillMaxWidth()
            .border(1.dp, Hairline, RoundedCornerShape(12.dp)),
        shape = RoundedCornerShape(12.dp),
        colors = CardDefaults.cardColors(containerColor = CardWhite),
        elevation = CardDefaults.cardElevation(defaultElevation = 0.dp),
    ) {
        Row(
            Modifier.fillMaxWidth().padding(10.dp),
            verticalAlignment = Alignment.Top,
        ) {
            Column(Modifier.weight(1f)) {
                Text(
                    rec.text.take(220) +
                        if (rec.text.length > 220) "…" else "",
                    color = InkStrong, fontSize = 13.sp, lineHeight = 18.sp,
                )
                Spacer(Modifier.height(3.dp))
                val err = rec.lastError.trim().removePrefix("❌").trim()
                val statusLine = when (rec.status) {
                    TgRecord.STATUS_DONE ->
                        "✅ 已接收 " + fmtTgTime(rec.doneAt) +
                            (if (rec.lastMessage.isNotEmpty())
                                " · " + rec.lastMessage.take(60) else "")
                    TgRecord.STATUS_FAILED ->
                        "❌ 失败：" + err.take(90)
                    else -> if (rec.attempts == 0) {
                        "⏳ 排队中，等待扫描"
                    } else {
                        "⏳ 待重试 · 已尝试 ${rec.attempts} 次" +
                            (if (rec.lastAttemptAt > 0)
                                "（${fmtTgTime(rec.lastAttemptAt)}）" else "") +
                            (if (err.isNotEmpty())
                                " · " + err.take(70) else "")
                    }
                }
                Text(statusLine, color = statusColor, fontSize = 11.sp,
                    lineHeight = 15.sp)
            }
            if (rec.status == TgRecord.STATUS_FAILED) {
                TextButton(onClick = {
                    Prefs.tgRecordUpdate(ctx, rec.id) {
                        it.copy(status = TgRecord.STATUS_PENDING,
                            attempts = 0, lastError = "", lastAttemptAt = 0L)
                    }
                    onChanged()
                }) { Text("重试") }
            }
            TextButton(onClick = {
                Prefs.tgRecordRemove(ctx, rec.id)
                onChanged()
            }) { Text("🗑") }
        }
    }
}
