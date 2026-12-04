import struct
from bisect import bisect_right


class BitmapSeats:
    """Index free seats by rank so callers can choose uniformly without expanding the bitmap."""

    def __init__(self, body: bytes):
        if len(body) % 8:
            raise ValueError("invalid seat bitmap length")
        self.words = []
        self.ends = []
        count = 0
        for (word,) in struct.iter_unpack("<Q", body):
            self.words.append(word)
            count += word.bit_count()
            self.ends.append(count)
        self.count = count

    def __len__(self):
        return self.count

    def __getitem__(self, rank):
        if not 0 <= rank < self.count:
            raise IndexError(rank)
        word_index = bisect_right(self.ends, rank)
        if word_index:
            rank -= self.ends[word_index - 1]
        word = self.words[word_index]
        for _ in range(rank):
            word &= word - 1
        offset = (word & -word).bit_length()
        return f"{word_index * 64 + offset:04d}"
