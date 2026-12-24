package jobs

var All = []any{
	OkJob{},
	FlakyJob{},
	DoomedJob{},
	ReleaserJob{},
	DeleterJob{},
	FixableJob{},
	FixableJobTwo{},
	BigJob{},
}
