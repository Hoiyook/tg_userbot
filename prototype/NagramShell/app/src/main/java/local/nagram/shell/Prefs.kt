package local.nagram.shell

import android.content.Context
import org.json.JSONArray
import org.json.JSONObject

/** 一条分享记录：id 是服务端幂等键，重投必须复用同一 id。
 *
 * relayedAt 非空 = 已转交给 bot（转交时刻 epoch 秒）——记录保留作为
 * 分享历史（2026-11-19 owner：要能看到哪些已转交、哪些在排队）；
 * 为空 = 仍在排队等待补投。 */
data class SpoolItem(val id: String, val text: String,
                     val relayedAt: Long? = null)

/** 一条 TG记录（2026-12-18）：待投递的 tg 链接+参数，直到 userbot 受理才完成。 */
data class TgRecord(
    val id: String,
    val text: String,
    val createdAt: Long,
    val status: String = STATUS_PENDING,
    val attempts: Int = 0,
    val lastError: String = "",
    val lastAttemptAt: Long = 0L,
    val doneAt: Long = 0L,
    val lastMessage: String = "",
) {
    companion object {
        const val STATUS_PENDING = "pending"   // 待发送/待重试
        const val STATUS_DONE = "done"         // userbot 已受理
        const val STATUS_FAILED = "failed"     // 确定性失败（停止自动重试）
    }
}

/**
 * 壳 app 的全部本地状态：服务器地址 / token / Telegram 中转配置 / 离线补投暂存。
 *
 * 两条入队通道（2026-11-01 定稿）：
 * - **Telegram 中转**（botToken + chatId 配置后优先）：app 持 bot token 经
 *   Bot API 把「🛰 <request_id> <原文>」发进 bot 对话，userbot 收到后走同一条
 *   入队链路。安卓单 VPN 限制下（Tailscale 与 Hiddify 互斥），这是唯一不依赖
 *   直连的通道——手机 Telegram 能通，它就能通。
 * - **HTTP 直连**（serverUrl 配置）：家里同一 WiFi 直达本地 API，回执更快。
 *
 * 离线补投：两条通道都不通时进 spool，每次 app 启动/回到前台/配置保存后
 * 自动重投；每条带独立 request_id，服务端据此拒绝重复受理。
 */
object Prefs {
    private const val NAME = "nagram_shell"
    private const val KEY_URL = "server_url"      // 家里地址（同一 WiFi）
    private const val KEY_AWAY = "away_url"       // 外网地址（Tailscale 等）
    private const val KEY_LAST_GOOD = "last_good_url"  // 探活赢家缓存
    private const val KEY_LOADED_BUILD = "loaded_build" // 看板加载时的构建号
    private const val KEY_TOKEN = "token"
    private const val KEY_BOT_TOKEN = "bot_token"
    private const val KEY_CHAT_ID = "chat_id"
    private const val KEY_SPOOL = "spool"
    private const val KEY_SPOOL_BACKUP = "spool_backup"
    // 上限全去（2026-11-19 owner：不限数量）——排队与历史都无上限

    private fun sp(ctx: Context) = ctx.getSharedPreferences(NAME, 0)

    private fun isHttp(s: String): Boolean =
        s.startsWith("http://") || s.startsWith("https://")

    /** 家里地址（同一 WiFi 时用，最快）。 */
    fun homeUrl(ctx: Context): String =
        sp(ctx).getString(KEY_URL, "")!!.trim().trimEnd('/')

    /** 外网地址（外出时用，如 Tailscale https://xxx.ts.net）。 */
    fun awayUrl(ctx: Context): String =
        sp(ctx).getString(KEY_AWAY, "")!!.trim().trimEnd('/')

    /** 上次探活赢家的 base（不带尾斜杠）；空 = 还没探过。 */
    fun lastGood(ctx: Context): String =
        sp(ctx).getString(KEY_LAST_GOOD, "")!!.trim().trimEnd('/')

    fun setLastGood(ctx: Context, base: String) {
        sp(ctx).edit().putString(KEY_LAST_GOOD, base.trim().trimEnd('/')).apply()
    }

    /** 看板上次加载时的服务端构建号（git short hash）；空 = 还没记过。
     *  ON_RESUME 时与 /api/version 比对，不一致就重载（2026-11-27）。 */
    fun loadedBuild(ctx: Context): String =
        sp(ctx).getString(KEY_LOADED_BUILD, "")!!.trim()

    fun setLoadedBuild(ctx: Context, commit: String) {
        sp(ctx).edit().putString(KEY_LOADED_BUILD, commit.trim()).apply()
    }

    /** 快速解析（不探活）：上次赢家优先 → 家里 → 外网。 */
    fun resolveCached(ctx: Context): String {
        val home = homeUrl(ctx)
        val away = awayUrl(ctx)
        return lastGood(ctx).ifEmpty {
            if (isHttp(home)) home else if (isHttp(away)) away else ""
        }
    }

    fun token(ctx: Context): String =
        sp(ctx).getString(KEY_TOKEN, "")!!.trim()

    /** 看板 401 时经 JS bridge 回写的 token（只改 token，保留其它字段）。 */
    fun saveToken(ctx: Context, token: String) {
        sp(ctx).edit().putString(KEY_TOKEN, token.trim()).apply()
    }

    fun botToken(ctx: Context): String =
        sp(ctx).getString(KEY_BOT_TOKEN, "")!!.trim()

    fun chatId(ctx: Context): String =
        sp(ctx).getString(KEY_CHAT_ID, "")!!.trim()

    fun telegramConfigured(ctx: Context): Boolean =
        botToken(ctx).isNotEmpty() && chatId(ctx).isNotEmpty()

    fun httpConfigured(ctx: Context): Boolean =
        isHttp(homeUrl(ctx)) || isHttp(awayUrl(ctx))

    /** 两条通道任一配好即算可用（分享优先 Telegram，看板用 HTTP） */
    fun configured(ctx: Context): Boolean =
        telegramConfigured(ctx) || httpConfigured(ctx)

    fun save(ctx: Context, homeUrl: String, awayUrl: String, token: String,
             botToken: String, chatId: String) {
        sp(ctx).edit()
            .putString(KEY_URL, homeUrl.trim().trimEnd('/'))
            .putString(KEY_AWAY, awayUrl.trim().trimEnd('/'))
            .putString(KEY_TOKEN, token.trim())
            .putString(KEY_BOT_TOKEN, botToken.trim())
            .putString(KEY_CHAT_ID, chatId.trim())
            // 地址变了，旧探活赢家不再可信，清掉让本轮重新探
            .putString(KEY_LAST_GOOD, "")
            .apply()
    }

    /** 读 spool；旧版纯字符串条目就地迁移成 {id,text}（只迁移一次）。 */
    private fun readSpool(ctx: Context): Pair<MutableList<SpoolItem>, Boolean> {
        val raw = sp(ctx).getString(KEY_SPOOL, "[]") ?: "[]"
        val arr = try {
            JSONArray(raw)
        } catch (e: Exception) {
            // 坏数据不静默丢弃：先留一份原文备份，便于人工找回
            sp(ctx).edit().putString(KEY_SPOOL_BACKUP, raw).apply()
            return Pair(mutableListOf<SpoolItem>(), true)
        }
        var migrated = false
        val out = mutableListOf<SpoolItem>()
        for (i in 0 until arr.length()) {
            when (val v = arr.opt(i)) {
                is JSONObject -> {
                    val id = v.optString("id")
                    val text = v.optString("text")
                    val relayed = if (v.has("relayed_at"))
                        v.optLong("relayed_at") else null
                    if (id.isNotEmpty()) {
                        out.add(SpoolItem(id, text, relayed))
                    } else {
                        out.add(SpoolItem(newSpoolId(), text))
                        migrated = true
                    }
                }
                is String -> {
                    out.add(SpoolItem(newSpoolId(), v))
                    migrated = true
                }
            }
        }
        return Pair(out, migrated)
    }

    private fun newSpoolId(): String =
        java.util.UUID.randomUUID().toString().replace("-", "")

    private fun writeSpool(ctx: Context, items: List<SpoolItem>) {
        val arr = JSONArray()
        items.forEach {
            val o = JSONObject().put("id", it.id).put("text", it.text)
            it.relayedAt?.let { t -> o.put("relayed_at", t) }
            arr.put(o)
        }
        sp(ctx).edit().putString(KEY_SPOOL, arr.toString()).apply()
    }

    /** 暂存一条（无上限——排队与历史都不限量，2026-11-19 owner）。 */
    @Synchronized
    fun spoolAdd(ctx: Context, text: String, id: String): Boolean {
        val (items, _) = readSpool(ctx)
        items.add(0, SpoolItem(id, text))   // 新条目在排队区最前（明细页倒序展示）
        writeSpool(ctx, items)
        return true
    }

    /** 补投成功：转排队 → 已转交（打时间戳保留为历史），无上限。 */
    @Synchronized
    fun spoolMarkRelayed(ctx: Context, id: String) {
        val (items, _) = readSpool(ctx)
        val now = System.currentTimeMillis() / 1000
        val out = items.map {
            if (it.id == id && it.relayedAt == null)
                it.copy(relayedAt = now) else it
        }
        writeSpool(ctx, out)
    }

    /** 已转交记录数（明细页计数用）。 */
    @Synchronized
    fun spoolRelayedCount(ctx: Context): Int =
        readSpool(ctx).first.count { it.relayedAt != null }

    /** 仍在排队的条目（补投循环用——只重投 relayedAt 为空的）。 */
    @Synchronized
    fun spoolRelayedPending(ctx: Context): List<SpoolItem> =
        readSpool(ctx).first.filter { it.relayedAt == null }

    @Synchronized
    fun spoolAll(ctx: Context): List<SpoolItem> {
        val (items, migrated) = readSpool(ctx)
        if (migrated) writeSpool(ctx, items)
        return items
    }

    /** 按 id 移除（绝不按文本全删——同链接多次分享是两条独立请求）。 */
    @Synchronized
    fun spoolRemove(ctx: Context, id: String) {
        val (items, _) = readSpool(ctx)
        writeSpool(ctx, items.filterNot { it.id == id })
    }

    // ── TG记录（2026-12-18）：tg 链接+参数本地暂存 + 参数标签 ──────────
    private const val KEY_TG_PARAMS = "tg_params"
    private const val KEY_TG_RECORDS = "tg_records"
    private const val KEY_TG_RECORDS_BACKUP = "tg_records_backup"

    /** 参数标签列表（点击追加到输入框链接末尾）。 */
    @Synchronized
    fun tgParams(ctx: Context): List<String> {
        val raw = sp(ctx).getString(KEY_TG_PARAMS, "[]") ?: "[]"
        return try {
            val arr = JSONArray(raw)
            (0 until arr.length()).mapNotNull { i ->
                arr.optString(i).trim().takeIf { it.isNotEmpty() }
            }.distinct()
        } catch (e: Exception) {
            emptyList()
        }
    }

    @Synchronized
    fun tgParamAdd(ctx: Context, param: String): Boolean {
        val p = param.trim()
        if (p.isEmpty()) return false
        val cur = tgParams(ctx)
        if (cur.contains(p)) return false
        val arr = JSONArray()
        (cur + p).forEach { arr.put(it) }
        sp(ctx).edit().putString(KEY_TG_PARAMS, arr.toString()).apply()
        return true
    }

    @Synchronized
    fun tgParamRemove(ctx: Context, param: String): Boolean {
        val cur = tgParams(ctx)
        if (!cur.contains(param)) return false
        val arr = JSONArray()
        cur.filterNot { it == param }.forEach { arr.put(it) }
        sp(ctx).edit().putString(KEY_TG_PARAMS, arr.toString()).apply()
        return true
    }

    private fun readTgRecords(ctx: Context): List<TgRecord> {
        val raw = sp(ctx).getString(KEY_TG_RECORDS, "[]") ?: "[]"
        val arr = try {
            JSONArray(raw)
        } catch (e: Exception) {
            sp(ctx).edit().putString(KEY_TG_RECORDS_BACKUP, raw).apply()
            return emptyList()
        }
        val out = mutableListOf<TgRecord>()
        for (i in 0 until arr.length()) {
            val o = arr.optJSONObject(i) ?: continue
            val id = o.optString("id")
            if (id.isEmpty()) continue
            out.add(TgRecord(
                id = id,
                text = o.optString("text"),
                createdAt = o.optLong("created_at"),
                status = o.optString("status", TgRecord.STATUS_PENDING)
                    .ifEmpty { TgRecord.STATUS_PENDING },
                attempts = o.optInt("attempts", 0),
                lastError = o.optString("last_error", ""),
                lastAttemptAt = o.optLong("last_attempt_at", 0L),
                doneAt = o.optLong("done_at", 0L),
                lastMessage = o.optString("last_message", ""),
            ))
        }
        return out
    }

    private fun writeTgRecords(ctx: Context, items: List<TgRecord>) {
        val arr = JSONArray()
        for (r in items) {
            arr.put(JSONObject()
                .put("id", r.id)
                .put("text", r.text)
                .put("created_at", r.createdAt)
                .put("status", r.status)
                .put("attempts", r.attempts)
                .put("last_error", r.lastError)
                .put("last_attempt_at", r.lastAttemptAt)
                .put("done_at", r.doneAt)
                .put("last_message", r.lastMessage))
        }
        sp(ctx).edit().putString(KEY_TG_RECORDS, arr.toString()).apply()
    }

    @Synchronized
    fun tgRecordsAll(ctx: Context): List<TgRecord> = readTgRecords(ctx)

    /** 暂存一条（新条目时间戳最新；无上限，同 spool 语义）。 */
    @Synchronized
    fun tgRecordAdd(ctx: Context, text: String, id: String): TgRecord? {
        val t = text.trim()
        if (t.isEmpty() || id.isEmpty()) return null
        val rec = TgRecord(id = id, text = t,
            createdAt = System.currentTimeMillis())
        writeTgRecords(ctx, listOf(rec) + readTgRecords(ctx))
        return rec
    }

    @Synchronized
    fun tgRecordUpdate(ctx: Context, id: String,
                       transform: (TgRecord) -> TgRecord) {
        val items = readTgRecords(ctx)
        var hit = false
        val out = items.map {
            if (it.id == id) {
                hit = true
                transform(it)
            } else it
        }
        if (hit) writeTgRecords(ctx, out)
    }

    @Synchronized
    fun tgRecordRemove(ctx: Context, id: String) {
        writeTgRecords(ctx, readTgRecords(ctx).filterNot { it.id == id })
    }
}
