package video

type VideoStats struct {
	LikedCount    uint `json:"liked_count"`
	DislikedCount uint `json:"disliked_count"`
	CommentCount  uint `json:"comment_count"`
}
