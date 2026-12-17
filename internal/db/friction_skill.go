package db

// FrictionSkillSQL returns the latest skill marker in the finding's session
// at or before ff's position. A finding without a call index follows every
// call in its message. Without a message ordinal it has no skill.
//
// Only the latest marker counts, even after the task ends, until another
// marker or compaction. Slash commands recorded as text and parent sessions'
// skills are invisible. As in skill analytics, reading SKILL.md or mentioning
// a catalog skill in Codebuff tool input can count without loading the skill.
func FrictionSkillSQL(sqlite bool) string {
	ordinal, join, compact := "sk.message_ordinal", "", "= TRUE"
	if sqlite {
		ordinal = "skm.ordinal"
		join = " JOIN messages skm ON skm.id = sk.message_id"
		compact = "= 1"
	}
	return `COALESCE((
		SELECT TRIM(sk.skill_name) FROM tool_calls sk` + join + `
		WHERE sk.session_id = ff.session_id AND ff.message_ordinal IS NOT NULL
			AND sk.skill_name IS NOT NULL AND TRIM(sk.skill_name) != ''
			AND (` + ordinal + ` < ff.message_ordinal OR
				(` + ordinal + ` = ff.message_ordinal AND
					(ff.call_index IS NULL OR sk.call_index <= ff.call_index)))
			AND NOT EXISTS (
				SELECT 1 FROM messages boundary
				WHERE boundary.session_id = ff.session_id AND boundary.is_compact_boundary ` + compact + `
					AND boundary.ordinal > ` + ordinal + ` AND boundary.ordinal <= ff.message_ordinal
			)
		ORDER BY ` + ordinal + ` DESC, sk.call_index DESC
		LIMIT 1
	), '')`
}
