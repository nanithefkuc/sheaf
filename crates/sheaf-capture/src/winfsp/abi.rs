//! WinFsp v2.2 C ABI types, constants, bitfields, and compile-time size assertions.
//!
//! Pinned to upstream WinFsp v2.2 (`inc/winfsp/fsctl.h` and `inc/winfsp/winfsp.h`,
//! Copyright (C) Bill Zissimopoulos). Used dynamically at runtime via [`super::loader`]
//! without requiring WinFsp headers or import libraries at build time.

use core::ffi::c_void;

pub type NtStatus = i32;

pub const FSP_FSCTL_DISK_DEVICE_NAME: &str = "WinFsp.Disk";

#[cfg(target_arch = "x86")]
pub const FSP_FSCTL_PRODUCT_FULL_REGKEY: &str = "Software\\WinFsp";
#[cfg(not(target_arch = "x86"))]
pub const FSP_FSCTL_PRODUCT_FULL_REGKEY: &str = "Software\\WOW6432Node\\WinFsp";

#[cfg(target_arch = "aarch64")]
pub const FSP_DLL_NAME: &str = "winfsp-a64.dll";
#[cfg(target_arch = "x86")]
pub const FSP_DLL_NAME: &str = "winfsp-x86.dll";
#[cfg(not(any(target_arch = "aarch64", target_arch = "x86")))]
pub const FSP_DLL_NAME: &str = "winfsp-x64.dll";

// WinFsp Cleanup flags (winfsp.h).
pub const FSP_CLEANUP_DELETE: u32 = 0x01;
pub const FSP_CLEANUP_SET_ALLOCATION_SIZE: u32 = 0x02;
pub const FSP_CLEANUP_SET_ARCHIVE_BIT: u32 = 0x10;
pub const FSP_CLEANUP_SET_LAST_ACCESS_TIME: u32 = 0x20;
pub const FSP_CLEANUP_SET_LAST_WRITE_TIME: u32 = 0x40;
pub const FSP_CLEANUP_SET_CHANGE_TIME: u32 = 0x80;

// Common NTSTATUS codes returned across WinFsp callbacks and helpers.
pub const STATUS_SUCCESS: NtStatus = 0;
pub const STATUS_BUFFER_OVERFLOW: NtStatus = 0x8000_0005u32 as i32;
pub const STATUS_INVALID_HANDLE: NtStatus = 0xC000_0008u32 as i32;
pub const STATUS_INVALID_DEVICE_REQUEST: NtStatus = 0xC000_0010u32 as i32;
pub const STATUS_END_OF_FILE: NtStatus = 0xC000_0011u32 as i32;
pub const STATUS_ACCESS_DENIED: NtStatus = 0xC000_0022u32 as i32;
pub const STATUS_OBJECT_NAME_INVALID: NtStatus = 0xC000_0033u32 as i32;
pub const STATUS_OBJECT_NAME_NOT_FOUND: NtStatus = 0xC000_0034u32 as i32;
pub const STATUS_OBJECT_NAME_COLLISION: NtStatus = 0xC000_0035u32 as i32;
pub const STATUS_INSUFFICIENT_RESOURCES: NtStatus = 0xC000_009Au32 as i32;
pub const STATUS_FILE_IS_A_DIRECTORY: NtStatus = 0xC000_00BAu32 as i32;
pub const STATUS_CANT_WAIT: NtStatus = 0xC000_00D8u32 as i32;
pub const STATUS_INTERNAL_ERROR: NtStatus = 0xC000_00E5u32 as i32;
pub const STATUS_DIRECTORY_NOT_EMPTY: NtStatus = 0xC000_0101u32 as i32;
pub const STATUS_NOT_A_DIRECTORY: NtStatus = 0xC000_0103u32 as i32;
pub const STATUS_REPARSE_POINT_NOT_RESOLVED: NtStatus = 0xC000_0280u32 as i32;

#[inline]
pub const fn nt_success(status: NtStatus) -> bool {
    status >= 0
}

// NT CreateOptions bits passed into Create/Open.
pub const FILE_DIRECTORY_FILE: u32 = 0x0000_0001;
pub const FILE_NON_DIRECTORY_FILE: u32 = 0x0000_0040;
pub const FILE_DELETE_ON_CLOSE: u32 = 0x0000_1000;

pub const FSP_FSCTL_VOLUME_PREFIX_U16S: usize = 192;
pub const FSP_FSCTL_VOLUME_FSNAME_U16S: usize = 16;

// `FspFsctlVolumeParams::flags0` bit positions (fsctl.h:208-238).
pub const VPARAM0_CASE_SENSITIVE_SEARCH: u32 = 1 << 0;
pub const VPARAM0_CASE_PRESERVED_NAMES: u32 = 1 << 1;
pub const VPARAM0_UNICODE_ON_DISK: u32 = 1 << 2;
pub const VPARAM0_PERSISTENT_ACLS: u32 = 1 << 3;
pub const VPARAM0_REPARSE_POINTS: u32 = 1 << 4;
pub const VPARAM0_REPARSE_POINTS_ACCESS_CHECK: u32 = 1 << 5;
pub const VPARAM0_NAMED_STREAMS: u32 = 1 << 6;
pub const VPARAM0_HARD_LINKS: u32 = 1 << 7;
pub const VPARAM0_EXTENDED_ATTRIBUTES: u32 = 1 << 8;
pub const VPARAM0_READ_ONLY_VOLUME: u32 = 1 << 9;
pub const VPARAM0_POST_CLEANUP_WHEN_MODIFIED_ONLY: u32 = 1 << 10;
pub const VPARAM0_PASS_QUERY_DIRECTORY_PATTERN: u32 = 1 << 11;
pub const VPARAM0_ALWAYS_USE_DOUBLE_BUFFERING: u32 = 1 << 12;
pub const VPARAM0_PASS_QUERY_DIRECTORY_FILE_NAME: u32 = 1 << 13;
pub const VPARAM0_FLUSH_AND_PURGE_ON_CLEANUP: u32 = 1 << 14;
pub const VPARAM0_DEVICE_CONTROL: u32 = 1 << 15;
pub const VPARAM0_UM_FILE_CONTEXT_IS_USER_CONTEXT2: u32 = 1 << 16;
pub const VPARAM0_UM_FILE_CONTEXT_IS_FULL_CONTEXT: u32 = 1 << 17;
pub const VPARAM0_UM_NO_REPARSE_POINTS_DIR_CHECK: u32 = 1 << 18;
pub const VPARAM0_ALLOW_OPEN_IN_KERNEL_MODE: u32 = 1 << 24;
pub const VPARAM0_SUPPORTS_POSIX_UNLINK_RENAME: u32 = 1 << 29;
pub const VPARAM0_POST_DISPOSITION_WHEN_NECESSARY_ONLY: u32 = 1 << 30;

// `FspFsctlVolumeParams::flags1` bit positions (fsctl.h:243-248).
pub const VPARAM1_VOLUME_INFO_TIMEOUT_VALID: u32 = 1 << 0;
pub const VPARAM1_DIR_INFO_TIMEOUT_VALID: u32 = 1 << 1;
pub const VPARAM1_SECURITY_TIMEOUT_VALID: u32 = 1 << 2;
pub const VPARAM1_STREAM_INFO_TIMEOUT_VALID: u32 = 1 << 3;
pub const VPARAM1_EA_TIMEOUT_VALID: u32 = 1 << 4;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct FspFsctlVolumeParams {
    pub version: u16,
    pub sector_size: u16,
    pub sectors_per_allocation_unit: u16,
    pub max_component_length: u16,
    pub volume_creation_time: u64,
    pub volume_serial_number: u32,
    pub transact_timeout: u32,
    pub irp_timeout: u32,
    pub irp_capacity: u32,
    pub file_info_timeout: u32,
    pub flags0: u32,
    pub prefix: [u16; FSP_FSCTL_VOLUME_PREFIX_U16S],
    pub file_system_name: [u16; FSP_FSCTL_VOLUME_FSNAME_U16S],
    pub flags1: u32,
    pub volume_info_timeout: u32,
    pub dir_info_timeout: u32,
    pub security_timeout: u32,
    pub stream_info_timeout: u32,
    pub ea_timeout: u32,
    pub fsext_control_code: u32,
    pub reserved32: [u32; 1],
    pub reserved64: [u64; 2],
}

impl Default for FspFsctlVolumeParams {
    fn default() -> Self {
        // SAFETY: all fields are primitive integers/arrays; zero is a valid initial state.
        let mut s: Self = unsafe { core::mem::zeroed() };
        s.version = core::mem::size_of::<Self>() as u16;
        s
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct FspFsctlVolumeInfo {
    pub total_size: u64,
    pub free_size: u64,
    pub volume_label_length: u16,
    pub volume_label: [u16; 32],
}

impl Default for FspFsctlVolumeInfo {
    fn default() -> Self {
        // SAFETY: all fields are integers; zero is valid.
        unsafe { core::mem::zeroed() }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct FspFsctlFileInfo {
    pub file_attributes: u32,
    pub reparse_tag: u32,
    pub allocation_size: u64,
    pub file_size: u64,
    pub creation_time: u64,
    pub last_access_time: u64,
    pub last_write_time: u64,
    pub change_time: u64,
    pub index_number: u64,
    pub hard_links: u32,
    pub ea_size: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct FspFsctlOpenFileInfo {
    pub file_info: FspFsctlFileInfo,
    pub normalized_name: *mut u16,
    pub normalized_name_size: u16,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct FspFsctlDirInfo {
    pub size: u16,
    pub file_info: FspFsctlFileInfo,
    pub padding: [u8; 24],
}

impl Default for FspFsctlDirInfo {
    fn default() -> Self {
        // SAFETY: all fields are integers/arrays; zero is valid.
        unsafe { core::mem::zeroed() }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct FspFsctlNotifyInfo {
    pub size: u16,
    pub filter: u32,
    pub action: u32,
}

#[repr(C)]
pub struct FspFileSystem {
    pub version: u16,
    pub user_context: *mut c_void,
    pub volume_name: [u16; 256],
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct FspFileSystemInterface {
    pub get_volume_info: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            volume_info: *mut FspFsctlVolumeInfo,
        ) -> NtStatus,
    >,
    pub set_volume_label: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            volume_label: *mut u16,
            volume_info: *mut FspFsctlVolumeInfo,
        ) -> NtStatus,
    >,
    pub get_security_by_name: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_name: *mut u16,
            p_file_attributes: *mut u32,
            security_descriptor: *mut c_void,
            p_security_descriptor_size: *mut usize,
        ) -> NtStatus,
    >,
    pub create: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_name: *mut u16,
            create_options: u32,
            granted_access: u32,
            file_attributes: u32,
            security_descriptor: *mut c_void,
            allocation_size: u64,
            p_file_context: *mut *mut c_void,
            file_info: *mut FspFsctlFileInfo,
        ) -> NtStatus,
    >,
    pub open: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_name: *mut u16,
            create_options: u32,
            granted_access: u32,
            p_file_context: *mut *mut c_void,
            file_info: *mut FspFsctlFileInfo,
        ) -> NtStatus,
    >,
    pub overwrite: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            file_attributes: u32,
            replace_file_attributes: u8,
            allocation_size: u64,
            file_info: *mut FspFsctlFileInfo,
        ) -> NtStatus,
    >,
    pub cleanup: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            file_name: *mut u16,
            flags: u32,
        ),
    >,
    pub close: Option<
        unsafe extern "system" fn(file_system: *mut FspFileSystem, file_context: *mut c_void),
    >,
    pub read: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            buffer: *mut c_void,
            offset: u64,
            length: u32,
            p_bytes_transferred: *mut u32,
        ) -> NtStatus,
    >,
    pub write: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            buffer: *mut c_void,
            offset: u64,
            length: u32,
            write_to_end_of_file: u8,
            constrained_io: u8,
            p_bytes_transferred: *mut u32,
            file_info: *mut FspFsctlFileInfo,
        ) -> NtStatus,
    >,
    pub flush: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            file_info: *mut FspFsctlFileInfo,
        ) -> NtStatus,
    >,
    pub get_file_info: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            file_info: *mut FspFsctlFileInfo,
        ) -> NtStatus,
    >,
    pub set_basic_info: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            file_attributes: u32,
            creation_time: u64,
            last_access_time: u64,
            last_write_time: u64,
            change_time: u64,
            file_info: *mut FspFsctlFileInfo,
        ) -> NtStatus,
    >,
    pub set_file_size: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            new_size: u64,
            set_allocation_size: u8,
            file_info: *mut FspFsctlFileInfo,
        ) -> NtStatus,
    >,
    pub can_delete: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            file_name: *mut u16,
        ) -> NtStatus,
    >,
    pub rename: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            file_name: *mut u16,
            new_file_name: *mut u16,
            replace_if_exists: u8,
        ) -> NtStatus,
    >,
    pub get_security: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            security_descriptor: *mut c_void,
            p_security_descriptor_size: *mut usize,
        ) -> NtStatus,
    >,
    pub set_security: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            security_information: u32,
            modification_descriptor: *mut c_void,
        ) -> NtStatus,
    >,
    pub read_directory: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            pattern: *mut u16,
            marker: *mut u16,
            buffer: *mut c_void,
            length: u32,
            p_bytes_transferred: *mut u32,
        ) -> NtStatus,
    >,
    pub resolve_reparse_points: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_name: *mut u16,
            reparse_point_index: u32,
            resolve_last_path_component: u8,
            p_io_status: *mut c_void,
            buffer: *mut c_void,
            p_size: *mut usize,
        ) -> NtStatus,
    >,
    pub get_reparse_point: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            file_name: *mut u16,
            buffer: *mut c_void,
            p_size: *mut usize,
        ) -> NtStatus,
    >,
    pub set_reparse_point: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            file_name: *mut u16,
            buffer: *mut c_void,
            size: usize,
        ) -> NtStatus,
    >,
    pub delete_reparse_point: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            file_name: *mut u16,
            buffer: *mut c_void,
            size: usize,
        ) -> NtStatus,
    >,
    pub get_stream_info: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            buffer: *mut c_void,
            length: u32,
            p_bytes_transferred: *mut u32,
        ) -> NtStatus,
    >,
    pub get_dir_info_by_name: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            file_name: *mut u16,
            dir_info: *mut FspFsctlDirInfo,
        ) -> NtStatus,
    >,
    pub control: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            control_code: u32,
            input_buffer: *mut c_void,
            input_buffer_length: u32,
            output_buffer: *mut c_void,
            output_buffer_length: u32,
            p_bytes_transferred: *mut u32,
        ) -> NtStatus,
    >,
    pub set_delete: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            file_name: *mut u16,
            delete_file: u8,
        ) -> NtStatus,
    >,
    pub create_ex: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_name: *mut u16,
            create_options: u32,
            granted_access: u32,
            file_attributes: u32,
            security_descriptor: *mut c_void,
            allocation_size: u64,
            extra_buffer: *mut c_void,
            extra_length: u32,
            extra_buffer_is_reparse_point: u8,
            p_file_context: *mut *mut c_void,
            file_info: *mut FspFsctlFileInfo,
        ) -> NtStatus,
    >,
    pub overwrite_ex: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            file_attributes: u32,
            replace_file_attributes: u8,
            allocation_size: u64,
            ea: *mut c_void,
            ea_length: u32,
            file_info: *mut FspFsctlFileInfo,
        ) -> NtStatus,
    >,
    pub get_ea: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            ea: *mut c_void,
            ea_length: u32,
            p_bytes_transferred: *mut u32,
        ) -> NtStatus,
    >,
    pub set_ea: Option<
        unsafe extern "system" fn(
            file_system: *mut FspFileSystem,
            file_context: *mut c_void,
            ea: *mut c_void,
            ea_length: u32,
            file_info: *mut FspFsctlFileInfo,
        ) -> NtStatus,
    >,
    pub obsolete0: Option<unsafe extern "system" fn() -> NtStatus>,
    pub dispatcher_stopped:
        Option<unsafe extern "system" fn(file_system: *mut FspFileSystem, normally: u8)>,
    pub reserved: [usize; 31],
}

impl Default for FspFileSystemInterface {
    fn default() -> Self {
        // SAFETY: all fields are Option<fn> or usize (all-zero = None / 0).
        unsafe { core::mem::zeroed() }
    }
}

const _: () = assert!(core::mem::size_of::<FspFsctlVolumeParams>() == 504);
const _: () = assert!(core::mem::size_of::<FspFsctlVolumeInfo>() == 88);
const _: () = assert!(core::mem::size_of::<FspFsctlFileInfo>() == 72);
const _: () = assert!(core::mem::size_of::<FspFsctlDirInfo>() == 104);
const _: () = assert!(core::mem::size_of::<FspFsctlNotifyInfo>() == 12);
const _: () = assert!(
    core::mem::size_of::<FspFileSystemInterface>() == 64 * core::mem::size_of::<usize>()
);
#[cfg(target_pointer_width = "64")]
const _: () = assert!(core::mem::size_of::<FspFsctlOpenFileInfo>() == 88);
#[cfg(target_pointer_width = "64")]
const _: () = assert!(core::mem::offset_of!(FspFileSystem, user_context) == 8);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn abi_struct_sizes_and_offsets_match_winfsp_v2_2() {
        assert_eq!(core::mem::size_of::<FspFsctlVolumeParams>(), 504);
        assert_eq!(core::mem::size_of::<FspFsctlVolumeInfo>(), 88);
        assert_eq!(core::mem::size_of::<FspFsctlFileInfo>(), 72);
        assert_eq!(core::mem::size_of::<FspFsctlDirInfo>(), 104);
        assert_eq!(core::mem::size_of::<FspFsctlNotifyInfo>(), 12);
        assert_eq!(
            core::mem::size_of::<FspFileSystemInterface>(),
            64 * core::mem::size_of::<usize>()
        );
        assert_eq!(
            core::mem::offset_of!(FspFsctlVolumeParams, flags0),
            36
        );
        assert_eq!(
            core::mem::offset_of!(FspFsctlVolumeParams, flags1),
            456
        );
        #[cfg(target_pointer_width = "64")]
        {
            assert_eq!(core::mem::size_of::<FspFsctlOpenFileInfo>(), 88);
            assert_eq!(core::mem::offset_of!(FspFileSystem, user_context), 8);
        }

        #[cfg(target_arch = "aarch64")]
        assert_eq!(FSP_DLL_NAME, "winfsp-a64.dll");
        #[cfg(target_arch = "x86_64")]
        assert_eq!(FSP_DLL_NAME, "winfsp-x64.dll");
        #[cfg(target_arch = "x86")]
        assert_eq!(FSP_DLL_NAME, "winfsp-x86.dll");

        #[cfg(target_arch = "x86")]
        assert_eq!(FSP_FSCTL_PRODUCT_FULL_REGKEY, "Software\\WinFsp");
        #[cfg(not(target_arch = "x86"))]
        assert_eq!(
            FSP_FSCTL_PRODUCT_FULL_REGKEY,
            "Software\\WOW6432Node\\WinFsp"
        );

        let vp = FspFsctlVolumeParams::default();
        assert_eq!(vp.version, 504);
        assert_eq!(
            VPARAM0_CASE_PRESERVED_NAMES
                | VPARAM0_UNICODE_ON_DISK
                | VPARAM0_PERSISTENT_ACLS
                | VPARAM0_PASS_QUERY_DIRECTORY_PATTERN
                | VPARAM0_UM_FILE_CONTEXT_IS_USER_CONTEXT2,
            (1 << 1) | (1 << 2) | (1 << 3) | (1 << 11) | (1 << 16)
        );
        assert_eq!(
            VPARAM1_DIR_INFO_TIMEOUT_VALID | VPARAM1_SECURITY_TIMEOUT_VALID,
            (1 << 1) | (1 << 2)
        );
    }
}
