@echo off
rem Keep vcvarsall and Cargo in one cmd process. Git Bash may shadow MSVC link.exe.
set "KERNEL_VCVARS="
pushd "%ProgramFiles(x86)%\Microsoft Visual Studio\Installer" || exit /b 1
for /f "delims=" %%I in ('vswhere.exe -latest -products * -find VC\Auxiliary\Build\vcvarsall.bat') do set "KERNEL_VCVARS=%%I"
popd
if not defined KERNEL_VCVARS (
  echo ::error::Visual Studio C++ tools not found
  exit /b 1
)
call "%KERNEL_VCVARS%" %1
exit /b %errorlevel%
