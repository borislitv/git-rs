use git_rs::{blame::Blame, http::Request, receive::ResourceProfile};
use std::{
    ffi::OsStr,
    io::{Cursor, ErrorKind, Read},
};

#[test]
fn receive_profile_is_opt_in_and_requires_exclusive_shared_admission() {
    assert_eq!(
        ResourceProfile::from_os_value(None).unwrap(),
        ResourceProfile::BaselineV1
    );
    assert!(ResourceProfile::from_os_value(Some(OsStr::new("large-v1"))).is_err());
    if usize::BITS < 64 {
        return;
    }
    for (name, expected) in [
        ("large-bootstrap-v1", ResourceProfile::LargeBootstrapV1),
        (
            "multipart-bootstrap-v1",
            ResourceProfile::MultipartBootstrapV1,
        ),
    ] {
        let profile = ResourceProfile::from_os_value(Some(OsStr::new(name))).unwrap();
        assert_eq!(profile, expected);
        assert!(Blame::new_with_resource_profiles(2, 0, Default::default(), profile).is_err());
        assert!(Blame::new_with_resource_profiles(1, 1, Default::default(), profile).is_err());
        let blame = Blame::new_with_resource_profiles(1, 0, Default::default(), profile).unwrap();
        assert_eq!(blame.cpu().receive_profile(), profile);
        assert_eq!(
            blame.resource_profile(),
            git_rs::blame::ResourceProfile::BaselineV1
        );
        assert!(blame.with_capacity(1, 1).is_err());
    }
}

#[test]
fn only_receive_post_can_exceed_the_default_http_length() {
    let request = |service: &str, length: u64| {
        Cursor::new(format!(
            "POST /team/project.git/git-{service}-pack HTTP/1.1\r\nContent-Type: application/x-git-{service}-pack-request\r\nContent-Length: {length}\r\n\r\n"
        ))
    };
    let large = ResourceProfile::LargeBootstrapV1;
    let multipart = ResourceProfile::MultipartBootstrapV1;
    let previous = 4608u64 << 20;
    assert!(Request::parse(&mut request("receive", previous)).is_err());
    assert!(Request::parse_with_receive_profile(&mut request("receive", previous), large).is_ok());
    assert!(
        Request::parse_with_receive_profile(&mut request("receive", previous + 1), large).is_err()
    );
    assert!(Request::parse_with_receive_profile(&mut request("upload", previous), large).is_err());
    // Header parsing need not allocate or accept the announced payload.
    assert!(
        Request::parse_with_receive_profile(&mut request("receive", u64::MAX), multipart).is_ok()
    );
    assert!(
        Request::parse_with_receive_profile(&mut request("upload", previous), multipart).is_err()
    );
}

#[test]
fn multipart_chunked_framing_has_no_fixed_pack_size_limit() {
    // Announce a chunk larger than the former ceiling without allocating it.
    // Multipart should consume the available byte and detect the truncation.
    for (profile, kind) in [
        (
            ResourceProfile::MultipartBootstrapV1,
            ErrorKind::UnexpectedEof,
        ),
        (ResourceProfile::LargeBootstrapV1, ErrorKind::InvalidData),
        (ResourceProfile::BaselineV1, ErrorKind::InvalidData),
    ] {
        let mut input = Cursor::new(b"POST /team/project.git/git-receive-pack HTTP/1.1\r\nContent-Type: application/x-git-receive-pack-request\r\nTransfer-Encoding: chunked\r\n\r\n200000000\r\nx");
        let request = Request::parse_with_receive_profile(&mut input, profile).unwrap();
        let mut body = request.body(&mut input);
        let mut byte = [0];
        if profile == ResourceProfile::MultipartBootstrapV1 {
            assert_eq!(body.read(&mut byte).unwrap(), 1);
            assert_eq!(byte, *b"x");
        }
        assert_eq!(body.read(&mut byte).unwrap_err().kind(), kind);
    }
}
