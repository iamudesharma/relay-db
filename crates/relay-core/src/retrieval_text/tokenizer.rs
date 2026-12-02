//! Default unicode61 tokenization for RelayDB's ordered positional index.
use crate::{Error, Result};

mod unicode61;

const MAX_TOKEN_BYTES: usize = 32 * 1024;

pub(crate) fn tokens(text: &str) -> Result<Vec<String>> {
    let mut tokens = Vec::new();
    let mut word = String::new();
    let mut started = false;
    for character in text.chars() {
        if character.is_ascii() {
            if character.is_ascii_alphanumeric() {
                started = true;
                word.push(character.to_ascii_lowercase());
            } else if started {
                emit(&mut tokens, &mut word)?;
                started = false;
            }
            continue;
        }

        let scalar = u32::from(character);
        let ranges = unicode61::NON_STARTERS;
        let separator = ranges
            .get(ranges.partition_point(|&(_, end, _)| end <= scalar))
            .filter(|&&(start, _, _)| start <= scalar);
        if let Some(&(_, _, continues_word)) = separator
            && !(continues_word && started)
        {
            if started {
                emit(&mut tokens, &mut word)?;
                started = false;
            }
            continue;
        }

        started = true;
        let folds = unicode61::FOLDS;
        match folds.binary_search_by_key(&scalar, |&(code, _)| code) {
            Ok(index) if folds[index].1 != 0 => word.push(
                char::from_u32(folds[index].1)
                    .expect("generated unicode61 tables hold valid scalars"),
            ),
            Ok(_) => (),
            Err(_) => word.push(character),
        }
    }
    if started {
        emit(&mut tokens, &mut word)?;
    }
    Ok(tokens)
}

fn emit(tokens: &mut Vec<String>, word: &mut String) -> Result<()> {
    if word.len() > MAX_TOKEN_BYTES {
        // FTS5 used this byte cap before SQLite exposed the vocabulary as text.
        // Folding can grow a token and leave invalid UTF-8 at that boundary.
        let clipped = std::str::from_utf8(&word.as_bytes()[..MAX_TOKEN_BYTES])
            .map_err(|error| Error::Storage(Box::new(error)))?;
        tokens.push(clipped.to_owned());
        word.clear();
    } else {
        tokens.push(std::mem::take(word));
    }
    Ok(())
}

#[cfg(all(test, feature = "sqlite-backend"))]
mod tests {
    use super::*;
    use rusqlite::Connection;

    fn reference() -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE VIRTUAL TABLE input USING fts5(body,tokenize='unicode61');
             CREATE VIRTUAL TABLE vocab USING fts5vocab(input,'instance');",
        )
        .unwrap();
        db
    }

    fn sqlite_tokens(db: &Connection, text: &str) -> rusqlite::Result<Vec<String>> {
        db.execute("DELETE FROM input", [])?;
        db.execute("INSERT INTO input(rowid,body) VALUES(1,?1)", [text])?;
        db.prepare("SELECT offset, term FROM vocab ORDER BY offset")?
            .query_map([], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })?
            .enumerate()
            .map(|(index, row)| {
                let (position, word) = row?;
                assert_eq!(index as i64, position);
                Ok(word)
            })
            .collect()
    }

    #[test]
    fn every_unicode_scalar_matches_fts_positions_alone_and_inside_words() {
        let db = reference();
        let mut chunk = String::new();
        let mut seen = 0;
        for c in (0..=char::MAX as u32).filter_map(char::from_u32) {
            use std::fmt::Write as _;
            write!(chunk, "{c}|a{c}z|").unwrap();
            seen += 1;
            if seen % 2048 == 0 {
                assert_eq!(
                    tokens(&chunk).unwrap(),
                    sqlite_tokens(&db, &chunk).unwrap(),
                    "through U+{:X}",
                    u32::from(c)
                );
                chunk.clear();
            }
        }
        assert_eq!(seen, 0x110000 - 0x800);
        assert_eq!(tokens(&chunk).unwrap(), sqlite_tokens(&db, &chunk).unwrap());
    }

    #[test]
    fn compound_sequences_and_folded_token_capacity_match_fts() {
        let db = reference();
        let compound = "\u{301}CAFÉ cafe\u{301}\u{302}—ộ|\u{302}\u{301}İstanbul\0İ 𐐀𐐨 台灣2|🫶|\u{ffff}CO-OP ä\u{030a}x";
        let boundary = "a".repeat(MAX_TOKEN_BYTES) + "a z";
        let aligned_fold = "Ⱥ".repeat(MAX_TOKEN_BYTES / 3) + "abxy";
        let broken_fold = "Ⱥ".repeat(MAX_TOKEN_BYTES / 3 + 1);
        for text in [compound, &boundary, &aligned_fold] {
            assert_eq!(tokens(text).unwrap(), sqlite_tokens(&db, text).unwrap());
        }
        assert!(sqlite_tokens(&db, &broken_fold).is_err());
        assert!(matches!(tokens(&broken_fold), Err(Error::Storage(_))));
    }
}
